// src/queue/outboxConsumer.ts
import pool from '../config/database';
import { SessionManager } from '../baileys/sessionManager';
import { HeartbeatService } from '../health/heartbeatService';
import { readDteFile } from '../utils/fileReader';

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const STUCK_PROCESSING_MINUTES = Math.max(2, Number(process.env.STUCK_PROCESSING_MINUTES || 5));
const REAP_INTERVAL_MS = 60_000;

export class OutboxConsumer {
    private sessionManager: SessionManager;
    private heartbeatService?: HeartbeatService;
    private isRunning: boolean = false;
    private intervalId: NodeJS.Timeout | null = null;
    private reapIntervalId: NodeJS.Timeout | null = null;
    private isProcessing: boolean = false;

    constructor(sessionManager: SessionManager, heartbeatService?: HeartbeatService) {
        this.sessionManager = sessionManager;
        this.heartbeatService = heartbeatService;
    }

    public start(pollIntervalMs: number = 10000) {
        if (this.isRunning) return;
        this.isRunning = true;
        console.log(`[OutboxConsumer] Iniciado loop de consumo con sondeo cada ${pollIntervalMs / 1000}s`);

        // Recuperar mensajes zombie atascados en 'processing' al iniciar y periódicamente
        void this.reapStuckProcessingMessages();
        this.reapIntervalId = setInterval(() => {
            void this.reapStuckProcessingMessages();
        }, REAP_INTERVAL_MS);

        // Ejecutar inmediatamente y luego por intervalo
        this.processBatch();
        this.intervalId = setInterval(() => this.processBatch(), pollIntervalMs);
    }

    public stop() {
        this.isRunning = false;
        if (this.intervalId) {
            clearInterval(this.intervalId);
            this.intervalId = null;
        }
        if (this.reapIntervalId) {
            clearInterval(this.reapIntervalId);
            this.reapIntervalId = null;
        }
        console.log('[OutboxConsumer] Loop detenido.');
    }

    private async reapStuckProcessingMessages(): Promise<void> {
        try {
            const { rowCount } = await pool.query(
                `UPDATE whatsapp_outbox
                 SET status = 'failed',
                     processing_started_at = NULL,
                     scheduled_at = NOW(),
                     last_error = COALESCE(last_error, 'Recuperado automáticamente tras quedar atascado en processing'),
                     updated_at = NOW()
                 WHERE status = 'processing'
                   AND COALESCE(processing_started_at, created_at) < NOW() - ($1::int * INTERVAL '1 minute')`,
                [STUCK_PROCESSING_MINUTES],
            );
            if (rowCount && rowCount > 0) {
                console.warn(
                    `[OutboxConsumer] Recuperados ${rowCount} mensaje(s) atascado(s) en 'processing' (> ${STUCK_PROCESSING_MINUTES} min).`,
                );
            }
        } catch (err: any) {
            console.error('[OutboxConsumer] Error recuperando mensajes atascados:', err?.message || err);
        }
    }

    private async recordWaMessageId(outboxId: number, waMessageId: string | null | undefined): Promise<void> {
        if (!waMessageId) return;
        try {
            await pool.query(
                `UPDATE whatsapp_outbox
                 SET wa_message_ids = array_append(COALESCE(wa_message_ids, '{}'), $1),
                     updated_at = NOW()
                 WHERE id = $2
                   AND NOT ($1 = ANY(COALESCE(wa_message_ids, '{}')))`,
                [waMessageId, outboxId],
            );
        } catch (err: any) {
            console.error(`[OutboxConsumer] No se pudo guardar wa_message_id ${waMessageId} para job ${outboxId}:`, err?.message || err);
        }
    }

    private async processBatch() {
        if (this.isProcessing || !this.isRunning) return;
        this.isProcessing = true;

        try {
            this.heartbeatService?.recordPoll();
            await this.processNextMessage();
        } catch (err: any) {
            const message = err?.message || String(err);
            console.error('[OutboxConsumer] Error procesando mensaje de la cola:', message);
            this.heartbeatService?.recordError(message);
        } finally {
            this.isProcessing = false;
        }
    }

    private async processNextMessage(): Promise<void> {
        const client = await pool.connect();
        let job: any = null;

        try {
            await client.query('BEGIN');

            // 1. Obtener mensaje pendiente o fallido reintentable utilizando SKIP LOCKED
            const { rows } = await client.query(`
                SELECT id, company_id, reference_type, reference_id, recipient_phone,
                       recipient_name, message_text, pdf_path, json_path, attempts, max_attempts
                FROM whatsapp_outbox
                WHERE status IN ('pending', 'failed') AND scheduled_at <= NOW() AND attempts < max_attempts
                ORDER BY id ASC
                LIMIT 1
                FOR UPDATE SKIP LOCKED
            `);

            if (rows.length === 0) {
                await client.query('COMMIT');
                return;
            }

            job = rows[0];

            // 2. Verificar si la empresa tiene WhatsApp conectado
            const sock = this.sessionManager.getSocket(job.company_id);
            if (!sock || !this.sessionManager.isConnected(job.company_id)) {
                console.log(`[OutboxConsumer] Mensaje ${job.id} pospuesto: la empresa ${job.company_id} no está conectada a WhatsApp.`);
                await client.query(`
                    UPDATE whatsapp_outbox 
                    SET scheduled_at = NOW() + INTERVAL '5 minutes',
                        last_error = 'Sesión de WhatsApp no conectada actualmente',
                        updated_at = NOW()
                    WHERE id = $1
                `, [job.id]);
                await client.query('COMMIT');
                return;
            }

            // Marcar mensaje en proceso
            await client.query(`
                UPDATE whatsapp_outbox 
                SET status = 'processing',
                    attempts = attempts + 1,
                    processing_started_at = NOW(),
                    updated_at = NOW()
                WHERE id = $1
            `, [job.id]);
            await client.query('COMMIT');

            // 3. Verificar si el número de teléfono existe en WhatsApp
            const lookupJid = `${job.recipient_phone}@s.whatsapp.net`;
            console.log(`[OutboxConsumer] Verificando número ${job.recipient_phone} en WhatsApp...`);

            const results = await sock.onWhatsApp(lookupJid);
            const match = results && results.length > 0 ? results[0] : undefined;
            const verified = Boolean(match?.exists);

            if (!verified) {
                console.warn(`[OutboxConsumer] Número ${job.recipient_phone} no está registrado en WhatsApp.`);
                await pool.query(`
                    UPDATE whatsapp_outbox 
                    SET status = 'invalid_number',
                        processing_started_at = NULL,
                        last_error = 'Número no registrado en WhatsApp',
                        updated_at = NOW()
                    WHERE id = $1
                `, [job.id]);
                return;
            }

            const targetJid = match?.jid || lookupJid;

            // 4. Jitter humano anti-ban (espera aleatoria entre 8 y 16 segundos)
            const jitterMs = Math.floor(Math.random() * (16000 - 8000 + 1)) + 8000;
            console.log(`[OutboxConsumer] Aplicando espera de ritmo anti-ban (${jitterMs / 1000}s) antes de enviar DTE ${job.reference_id}...`);
            await sleep(jitterMs);

            // 5. Cargar archivos adjuntos (PDF y JSON)
            console.log(`[OutboxConsumer] Cargando adjuntos para DTE ${job.reference_id}...`);
            const pdfBuffer = await readDteFile(job.pdf_path);
            const jsonBuffer = await readDteFile(job.json_path);

            // 6. Enviar mensajes en secuencia y registrar wa_message_ids de inmediato
            // A. Cuerpo del comprobante en texto
            console.log(`[OutboxConsumer] Transmitiendo texto a ${targetJid}...`);
            const sentText = await sock.sendMessage(targetJid, { text: job.message_text });
            await this.recordWaMessageId(job.id, sentText?.key?.id);

            // Pequeño retardo entre mensajes de la misma factura (1.5 segundos)
            await sleep(1500);

            // B. Representación Gráfica (PDF)
            console.log(`[OutboxConsumer] Transmitiendo PDF a ${targetJid}...`);
            const sentPdf = await sock.sendMessage(targetJid, {
                document: pdfBuffer,
                mimetype: 'application/pdf',
                fileName: `${job.reference_id}.pdf`
            });
            await this.recordWaMessageId(job.id, sentPdf?.key?.id);

            await sleep(1500);

            // C. Estructura Electrónica firmada (JSON)
            console.log(`[OutboxConsumer] Transmitiendo JSON a ${targetJid}...`);
            const sentJson = await sock.sendMessage(targetJid, {
                document: jsonBuffer,
                mimetype: 'application/json',
                fileName: `${job.reference_id}.json`
            });
            await this.recordWaMessageId(job.id, sentJson?.key?.id);

            // 7. Marcar éxito (preservar delivery_status si un ACK ya llegó antes de este UPDATE)
            await pool.query(`
                UPDATE whatsapp_outbox 
                SET status = 'sent',
                    sent_at = NOW(),
                    processing_started_at = NULL,
                    delivery_status = COALESCE(delivery_status, 'server_ack'),
                    last_error = null,
                    updated_at = NOW()
                WHERE id = $1
            `, [job.id]);

            this.heartbeatService?.recordError(null);
            console.log(`[OutboxConsumer] ✅ DTE ${job.reference_id} entregado con éxito por WhatsApp a ${job.recipient_phone}`);

        } catch (error: any) {
            const errorMsg = error?.message || String(error);
            console.error(`[OutboxConsumer] ❌ Error procesando mensaje ${job?.id}:`, errorMsg);
            this.heartbeatService?.recordError(errorMsg);
            if (job) {
                await pool.query(`
                    UPDATE whatsapp_outbox 
                    SET status = 'failed', 
                        processing_started_at = NULL,
                        last_error = $1,
                        scheduled_at = NOW() + INTERVAL '10 minutes',
                        updated_at = NOW()
                    WHERE id = $2
                `, [errorMsg, job.id]);
            }
        } finally {
            client.release();
        }
    }
}
