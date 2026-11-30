import { InjectQueue } from '@nestjs/bullmq';
import { Controller, Get } from '@nestjs/common';
import { Queue } from 'bullmq';
import { PrismaService } from '../prisma/prisma.service.js';
import { QUEUE_NAMES } from '../queue/queue.constants.js';

@Controller('health')
export class HealthController {
  constructor(
    private readonly prisma: PrismaService,
    @InjectQueue(QUEUE_NAMES.MAINTENANCE) private readonly maintenance: Queue,
  ) {}

  @Get()
  async health(): Promise<{ ok: boolean; mysql: boolean; redis: boolean }> {
    const mysql = await this.prisma
      .$queryRaw`SELECT 1`
      .then(() => true)
      .catch(() => false);
    const redis = await this.maintenance
      .getBackend()
      .client.then((client) => client.runCommand('ping', []))
      .then((reply) => reply === 'PONG')
      .catch(() => false);
    return { ok: mysql && redis, mysql, redis };
  }
}
