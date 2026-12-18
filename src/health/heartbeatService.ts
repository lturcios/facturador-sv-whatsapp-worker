// src/health/heartbeatService.ts
import os from 'os';
import pool from '../config/database';
import { SessionManager } from '../baileys/sessionManager';

// eslint-disable-next-line @typescript-eslint/no-var-requires
const pkg = require('../../package.json');

export interface WorkerHealthSnapshot {
    workerId: string;
    hostname: string;
    pid: number;
    baileysVersion: string;
    uptimeSec: number;
    connectedSessions: number;
    totalSessions: number;
    connectedCompanyIds: number[];
    lastPollAt: string | null;
    lastError: string | null;
    startedAt: string;
    lastHeartbeatAt: string | null;
}

export class HeartbeatService {
    private readonly workerId: string;
    private readonly hostname: string;
    private readonly baileysVersion: string;
    private readonly startedAt: Date;
    private readonly sessionManager: SessionManager;

    private intervalId: NodeJS.Timeout | null = null;
    private lastPollAt: Date | null = null;
    private lastError: string | null = null;
    private lastHeartbeatAt: Date | null = null;
    private missingTableWarned = false;

    constructor(sessionManager: SessionManager) {
        this.sessionManager = sessionManager;
        this.workerId = process.env.WORKER_ID || 'default';
        this.hostname = os.hostname();
        this.baileysVersion = String(pkg?.dependencies?.['@whiskeysockets/baileys'] || 'unknown');
        this.startedAt = new Date();
    }

    public recordPoll(): void {
        this.lastPollAt = new Date();
    }

    public recordError(errorMessage: string | null): void {
        this.lastError = errorMessage ? errorMessage.slice(0, 1000) : null;
    }

    public getSnapshot(): WorkerHealthSnapshot {
        const stats = this.sessionManager.getStats();
        return {
            workerId: this.workerId,
            hostname: this.hostname,
            pid: process.pid,
            baileysVersion: this.baileysVersion,
            uptimeSec: Math.floor(process.uptime()),
            connectedSessions: stats.connectedSessions,
            totalSessions: stats.totalSessions,
            connectedCompanyIds: stats.connectedCompanyIds,
            lastPollAt: this.lastPollAt ? this.lastPollAt.toISOString() : null,
            lastError: this.lastError,
            startedAt: this.startedAt.toISOString(),
            lastHeartbeatAt: this.lastHeartbeatAt ? this.lastHeartbeatAt.toISOString() : null,
        };
    }

    public async beat(): Promise<void> {
        const snap = this.getSnapshot();
        try {
            await pool.query(
                `INSERT INTO whatsapp_worker_health (
                    worker_id, hostname, pid, baileys_version, uptime_sec,
                    connected_sessions, total_sessions, last_poll_at, last_error,
                    started_at, last_heartbeat_at
                 ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, NOW())
                 ON CONFLICT (worker_id)
                 DO UPDATE SET
                    hostname = EXCLUDED.hostname,
                    pid = EXCLUDED.pid,
                    baileys_version = EXCLUDED.baileys_version,
                    uptime_sec = EXCLUDED.uptime_sec,
                    connected_sessions = EXCLUDED.connected_sessions,
                    total_sessions = EXCLUDED.total_sessions,
                    last_poll_at = EXCLUDED.last_poll_at,
                    last_error = EXCLUDED.last_error,
                    started_at = EXCLUDED.started_at,
                    last_heartbeat_at = NOW()`,
                [
                    snap.workerId,
                    snap.hostname,
                    snap.pid,
                    snap.baileysVersion,
                    snap.uptimeSec,
                    snap.connectedSessions,
                    snap.totalSessions,
                    this.lastPollAt,
                    this.lastError,
                    this.startedAt,
                ],
            );
            this.lastHeartbeatAt = new Date();
            this.missingTableWarned = false;
        } catch (err: any) {
            if (err?.code === '42P01') {
                if (!this.missingTableWarned) {
                    console.warn(
                        '[HeartbeatService] Tabla whatsapp_worker_health no existe aún. Ejecuta migrate_whatsapp_observability.ts.',
                    );
                    this.missingTableWarned = true;
                }
                return;
            }
            console.error('[HeartbeatService] Error registrando heartbeat:', err?.message || err);
        }
    }

    public start(intervalMs: number = Number(process.env.HEARTBEAT_INTERVAL_MS || 30_000)): void {
        if (this.intervalId) return;
        const safeInterval = Math.max(5_000, intervalMs);
        void this.beat();
        this.intervalId = setInterval(() => {
            void this.beat();
        }, safeInterval);
        console.log(`[HeartbeatService] Iniciado cada ${safeInterval / 1000}s (workerId=${this.workerId})`);
    }

    public stop(): void {
        if (this.intervalId) {
            clearInterval(this.intervalId);
            this.intervalId = null;
        }
    }
}
