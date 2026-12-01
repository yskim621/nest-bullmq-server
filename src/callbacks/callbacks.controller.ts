import {
  Body,
  Controller,
  HttpCode,
  HttpStatus,
  Post,
  StandardSchemaValidationPipe,
  UsePipes,
} from '@nestjs/common';
import type { RenderCallback } from './callbacks.schemas.js';
import { renderCallbackSchema } from './callbacks.schemas.js';
import { CallbackService, ReceiveResult } from './callbacks.service.js';

@Controller('callbacks')
@UsePipes(StandardSchemaValidationPipe)
export class CallbacksController {
  constructor(private readonly callbacks: CallbackService) {}

  @Post('render')
  @HttpCode(HttpStatus.OK)
  render(
    @Body({ schema: renderCallbackSchema }) body: RenderCallback,
  ): Promise<ReceiveResult> {
    return this.callbacks.receive(body);
  }
}
