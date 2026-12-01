import { Processor, WorkerHost } from '@nestjs/bullmq';
import { Job, UnrecoverableError } from 'bullmq';
import { JOB_NAMES, QUEUE_NAMES } from '../queue/queue.constants.js';
import { MaintenanceService } from './maintenance.service.js';

@Processor(QUEUE_NAMES.MAINTENANCE, { concurrency: 1 })
export class MaintenanceProcessor extends WorkerHost {
  constructor(private readonly maintenance: MaintenanceService) {
    super();
  }

  process(job: Job): Promise<number> {
    switch (job.name) {
      case JOB_NAMES.RECONCILE:
        return this.maintenance.reconcileQueued();
      case JOB_NAMES.STALE_LEASE:
        return this.maintenance.recoverStaleLeases();
      case JOB_NAMES.CALLBACK_TIMEOUT:
        return this.maintenance.resolveCallbackTimeouts();
      case JOB_NAMES.RETENTION:
        return this.maintenance.purgeExpired();
      default:
        throw new UnrecoverableError(
          `unknown maintenance job "${job.name}" on ${QUEUE_NAMES.MAINTENANCE} queue`,
        );
    }
  }
}
