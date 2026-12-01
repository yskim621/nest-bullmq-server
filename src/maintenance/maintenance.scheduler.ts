import { InjectQueue } from '@nestjs/bullmq';
import { Injectable, OnApplicationBootstrap } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Queue } from 'bullmq';
import { AppConfig } from '../config/env.js';
import { JOB_NAMES, QUEUE_NAMES } from '../queue/queue.constants.js';

const RETENTION_EVERY_MS = 3_600_000;

@Injectable()
export class MaintenanceScheduler implements OnApplicationBootstrap {
  constructor(
    @InjectQueue(QUEUE_NAMES.MAINTENANCE) private readonly queue: Queue,
    private readonly config: ConfigService<AppConfig, true>,
  ) {}

  async onApplicationBootstrap(): Promise<void> {
    const reconcileMs = this.config.get('RECONCILE_INTERVAL_MS', {
      infer: true,
    });
    const callbackMs = this.config.get('CALLBACK_TIMEOUT_MS', { infer: true });
    await Promise.all([
      this.schedule(JOB_NAMES.RECONCILE, reconcileMs),
      this.schedule(JOB_NAMES.STALE_LEASE, reconcileMs),
      this.schedule(JOB_NAMES.CALLBACK_TIMEOUT, callbackMs),
      this.schedule(JOB_NAMES.RETENTION, RETENTION_EVERY_MS),
    ]);
  }

  private schedule(name: string, every: number): Promise<unknown> {
    return this.queue.upsertJobScheduler(name, { every }, { name });
  }
}
