import { Injectable } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { AppConfig } from '../config/env.js';
import { PrismaService } from '../prisma/prisma.service.js';
import { StepDispatcher } from './step-dispatcher.js';
import { StepStateMachine } from './step-state-machine.js';

@Injectable()
export class StepProcessorDeps {
  constructor(
    readonly prisma: PrismaService,
    readonly stateMachine: StepStateMachine,
    readonly dispatcher: StepDispatcher,
    readonly config: ConfigService<AppConfig, true>,
  ) {}
}
