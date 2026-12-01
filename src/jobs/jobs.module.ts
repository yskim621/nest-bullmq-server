import { Module } from '@nestjs/common';
import { DeadLettersController } from './dead-letters.controller.js';
import { JobsController } from './jobs.controller.js';
import { JobsService } from './jobs.service.js';

@Module({
  controllers: [JobsController, DeadLettersController],
  providers: [JobsService],
})
export class JobsModule {}
