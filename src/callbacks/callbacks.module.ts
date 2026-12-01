import { Module } from '@nestjs/common';
import { CallbacksController } from './callbacks.controller.js';
import { CallbackService } from './callbacks.service.js';

@Module({
  controllers: [CallbacksController],
  providers: [CallbackService],
  exports: [CallbackService],
})
export class CallbacksModule {}
