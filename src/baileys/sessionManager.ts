// src/baileys/sessionManager.ts
import makeWASocket, {
    DisconnectReason,
    useMultiFileAuthState,
    makeCacheableSignalKeyStore,
    WASocket,
    Browsers,
    fetchLatestBaileysVersion
} from '@whiskeysockets/baileys';
import { Boom } from '@hapi/boom';
import qrcode from 'qrcode';
import pino from 'pino';
import path from 'path';
import fs from 'fs/promises';
import pool from '../config/database';
import { computeReconnectDelayMs, mapWaMessageStatus } from '../utils/deliveryStatus';

export class SessionManager {
    private sockets: Map<number, WASocket> = new Map();
    private connectedCompanies: Set<number> = new Set();
    private reconnectTimeouts: Map<number, NodeJS.Timeout> = new Map();
    private reconnectAttempts: Map<number, number> = new Map();
    private baseSessionsDir: string;

    constructor() {
        this.baseSessionsDir = path.resolve(process.env.SESSIONS_DIR || './sessions_data');
    }

    private getSessionPath(companyId: number): string {
        return path.join(this.baseSessionsDir, `company_${companyId}`);
    }

    /**
     * Obtiene el socket activo de una empresa si está conectado.
     */
    public getSocket(companyId: number): WASocket | undefined {
        return this.sockets.get(companyId);
    }

    /**
     * Verifica si la sesión de una empresa está conectada y lista para enviar.
     */
    public isConnected(companyId: number): boolean {
        return this.sockets.has(companyId) && this.connectedCompanies.has(companyId);
    }

    public getSessionDiagnostics(companyId: number): {
        isConnected: boolean;
        hasSocket: boolean;
        reconnectAttempts: number;
    } {
        return {
            isConnected: this.isConnected(companyId),
            hasSocket: this.sockets.has(companyId),
            reconnectAttempts: this.reconnectAttempts.get(companyId) ?? 0,
        };
    }

    public getStats(): {
        connectedSessions: number;
        totalSessions: number;
        connectedCompanyIds: number[];
    } {
        const connectedCompanyIds = Array.from(this.connectedCompanies).sort((a, b) => a - b);
        return {
            connectedSessions: connectedCompanyIds.length,
            totalSessions: this.sockets.size,
            connectedCompanyIds,
        };
    }

    /**
     * Inicializa o recupera la sesión de Baileys para una empresa.
     */
    public async initOrGetSession(companyId: number): Promise<WASocket> {
        // Si ya existe un socket activo en memoria, retornarlo
        const existing = this.sockets.get(companyId);
        if (existing) {
            return existing;
        }

        const pendingReconnect = this.reconnectTimeouts.get(companyId);
        if (pendingReconnect) {
            clearTimeout(pendingReconnect);
            this.reconnectTimeouts.delete(companyId);
        }

        const sessionPath = this.getSessionPath(companyId);
        await fs.mkdir(sessionPath, { recursive: true });

        const { state, saveCreds } = await useMultiFileAuthState(sessionPath);
        const logger = pino({ level: process.env.BAILEYS_LOG_LEVEL || 'silent' });

        let waVersion: [number, number, number] | undefined;
        try {
            const { version, isLatest } = await fetchLatestBaileysVersion();
            waVersion = version;
            console.log(`[Empresa ${companyId}] Usando WA Web v${version.join('.')} (latest: ${isLatest})`);
        } catch (err: any) {
            console.warn(`[Empresa ${companyId}] No se pudo consultar versión WA Web; usando default de Baileys:`, err?.message);
        }

        const sock = makeWASocket({
            ...(waVersion ? { version: waVersion } : {}),
            auth: {
                creds: state.creds,
                keys: makeCacheableSignalKeyStore(state.keys, logger),
            },
            logger,
            browser: Browsers.ubuntu('Chrome'),
            connectTimeoutMs: 60000,
            defaultQueryTimeoutMs: 60000,
            syncFullHistory: false
        });

        this.sockets.set(companyId, sock);

        // Guardar credenciales criptográficas cada vez que se actualicen
        sock.ev.on('creds.update', saveCreds);

        // Tracking de entrega real (SERVER_ACK / DELIVERY_ACK / READ)
        sock.ev.on('messages.update', async (updates) => {
            for (const item of updates) {
                const msgId = item?.key?.id;
                if (!item?.key?.fromMe || !msgId || item.update?.status === undefined || item.update?.status === null) {
                    continue;
                }
                const mapped = mapWaMessageStatus(item.update.status);
                if (!mapped) continue;

                try {
                    await pool.query(
                        `UPDATE whatsapp_outbox
                         SET delivery_status = CASE
                                 WHEN $3 = 'read' THEN 'read'
                                 WHEN $3 = 'delivered' AND COALESCE(delivery_status, '') <> 'read' THEN 'delivered'
                                 WHEN $3 = 'server_ack' AND COALESCE(delivery_status, '') NOT IN ('delivered', 'read') THEN 'server_ack'
                                 WHEN $3 = 'error' AND COALESCE(delivery_status, '') NOT IN ('delivered', 'read') THEN 'error'
                                 ELSE delivery_status
                             END,
                             delivered_at = CASE
                                 WHEN $3 IN ('delivered', 'read') AND delivered_at IS NULL THEN NOW()
                                 ELSE delivered_at
                             END,
                             read_at = CASE
                                 WHEN $3 = 'read' AND read_at IS NULL THEN NOW()
                                 ELSE read_at
                             END,
                             updated_at = NOW()
                         WHERE company_id = $1 AND $2 = ANY(wa_message_ids)`,
                        [companyId, msgId, mapped],
                    );
                } catch (ackErr: any) {
                    if (ackErr?.code !== '42703') {
                        console.error(
                            `[Empresa ${companyId}] Error actualizando ACK (${mapped}) para mensaje ${msgId}:`,
                            ackErr?.message || ackErr,
                        );
                    }
                }
            }
        });

        // Monitoreo de ciclo de vida de conexión
        sock.ev.on('connection.update', async (update) => {
            const { connection, lastDisconnect, qr } = update;

            // 1. Emitir código QR para el frontend
            if (qr) {
                try {
                    const qrDataUrl = await qrcode.toDataURL(qr);
                    await pool.query(
                        `UPDATE whatsapp_sessions 
                         SET status = 'qr_ready', qr_code = $1, session_dir = $2, updated_at = NOW() 
                         WHERE company_id = $3`,
                        [qrDataUrl, sessionPath, companyId]
                    );
                    console.log(`[Empresa ${companyId}] Código QR generado y disponible para el frontend.`);

                    try {
                        const terminalQr = await qrcode.toString(qr, { type: 'terminal', small: true });
                        console.log(`\n--- [Empresa ${companyId}] ESCANEAR QR EN TERMINAL ---\n${terminalQr}\n`);
                    } catch {}
                } catch (qrErr: any) {
                    console.error(`[Empresa ${companyId}] Error al generar DataURL de QR:`, qrErr);
                }
            }

            // 2. Conexión establecida con éxito
            if (connection === 'open') {
                this.connectedCompanies.add(companyId);
                this.reconnectAttempts.delete(companyId);
                const rawPhone = sock.user?.id ? sock.user.id.split(':')[0].split('@')[0] : null;
                console.log(`[Empresa ${companyId}] WhatsApp Conectado exitosamente. Teléfono: ${rawPhone}`);

                await pool.query(
                    `UPDATE whatsapp_sessions 
                     SET status = 'connected', qr_code = null, phone_number = $1, 
                         is_active = true, last_connected_at = NOW(), 
                         last_disconnect_reason = null, reconnect_attempts = 0,
                         disconnected_since = null, updated_at = NOW() 
                     WHERE company_id = $2`,
                    [rawPhone, companyId]
                );
            }

            // 3. Conexión cerrada o interrumpida
            if (connection === 'close') {
                this.connectedCompanies.delete(companyId);
                const statusCode = (lastDisconnect?.error as Boom)?.output?.statusCode;
                const isLoggedOut = statusCode === DisconnectReason.loggedOut;

                console.warn(`[Empresa ${companyId}] Conexión cerrada con código: ${statusCode}. LoggedOut: ${isLoggedOut}`);

                if (isLoggedOut) {
                    // El cliente cerró sesión explícitamente desde su teléfono móvil
                    console.warn(`[Empresa ${companyId}] Sesión revocada desde la app móvil. Limpiando credenciales.`);
                    this.sockets.delete(companyId);
                    this.reconnectAttempts.delete(companyId);

                    try {
                        await fs.rm(sessionPath, { recursive: true, force: true });
                    } catch (rmErr) {
                        console.error(`Error borrando directorio de sesión de empresa ${companyId}:`, rmErr);
                    }

                    await pool.query(
                        `UPDATE whatsapp_sessions 
                         SET status = 'disconnected', qr_code = null, is_active = false, 
                             last_disconnect_reason = 'Sesión revocada desde la app de WhatsApp del teléfono',
                             reconnect_attempts = 0,
                             disconnected_since = COALESCE(disconnected_since, NOW()),
                             updated_at = NOW() 
                         WHERE company_id = $1`,
                        [companyId]
                    );
                } else {
                    // Desconexión temporal (red, reinicio de servidor de WhatsApp, timeout)
                    this.sockets.delete(companyId);
                    const nextAttempt = (this.reconnectAttempts.get(companyId) ?? 0) + 1;
                    this.reconnectAttempts.set(companyId, nextAttempt);
                    const delayMs = computeReconnectDelayMs(nextAttempt);

                    await pool.query(
                        `UPDATE whatsapp_sessions 
                         SET status = 'connecting', 
                             last_disconnect_reason = $1,
                             reconnect_attempts = $2,
                             disconnected_since = COALESCE(disconnected_since, NOW()),
                             updated_at = NOW() 
                         WHERE company_id = $3`,
                        [`Reconectando tras caída temporal (código ${statusCode ?? 'desconocido'}, intento #${nextAttempt})`, nextAttempt, companyId]
                    );

                    // Reintentar conexión automática con backoff exponencial (5s -> 60s)
                    const timeout = setTimeout(() => {
                        console.log(`[Empresa ${companyId}] Reintentando reconexión automática (intento #${nextAttempt})...`);
                        this.initOrGetSession(companyId).catch(err => {
                            console.error(`[Empresa ${companyId}] Fallo al reconectar:`, err.message);
                        });
                    }, delayMs);

                    this.reconnectTimeouts.set(companyId, timeout);
                }
            }
        });

        return sock;
    }

    /**
     * Cierra y destruye la sesión de una empresa (desconexión manual).
     */
    public async disconnectSession(companyId: number): Promise<void> {
        const timeout = this.reconnectTimeouts.get(companyId);
        if (timeout) {
            clearTimeout(timeout);
            this.reconnectTimeouts.delete(companyId);
        }

        const sock = this.sockets.get(companyId);
        this.connectedCompanies.delete(companyId);
        this.reconnectAttempts.delete(companyId);
        if (sock) {
            try {
                await sock.logout();
            } catch (err) {
                // Ignore logout errors if socket already closed
            }
            this.sockets.delete(companyId);
        }

        const sessionPath = this.getSessionPath(companyId);
        try {
            await fs.rm(sessionPath, { recursive: true, force: true });
        } catch (err) {
            console.error(`Error al borrar carpeta de sesión:`, err);
        }

        await pool.query(
            `UPDATE whatsapp_sessions 
             SET status = 'disconnected', qr_code = null, is_active = false, 
                 last_disconnect_reason = 'Desconectado manualmente desde el panel',
                 reconnect_attempts = 0,
                 disconnected_since = NOW(),
                 updated_at = NOW() 
             WHERE company_id = $1`,
            [companyId]
        );
    }

    /**
     * Restaura automáticamente las sesiones que estaban conectadas antes de reiniciar el worker.
     */
    public async autoRestoreSessions(): Promise<void> {
        try {
            const { rows } = await pool.query(
                `SELECT company_id FROM whatsapp_sessions WHERE status = 'connected' OR is_active = true`
            );

            console.log(`[SessionManager] Restaurando ${rows.length} sesiones activas tras inicio...`);

            for (const row of rows) {
                const sessionPath = this.getSessionPath(row.company_id);
                try {
                    await fs.access(sessionPath);
                    console.log(`[SessionManager] Reconectando empresa ${row.company_id}...`);
                    await this.initOrGetSession(row.company_id);
                } catch {
                    console.log(`[SessionManager] Directorio de sesión ausente para empresa ${row.company_id}. Marcando desconectada.`);
                    await pool.query(
                        `UPDATE whatsapp_sessions SET status = 'disconnected', is_active = false WHERE company_id = $1`,
                        [row.company_id]
                    );
                }
            }
        } catch (error: any) {
            console.error('[SessionManager] Error restaurando sesiones automáticas:', error.message);
        }
    }
}
