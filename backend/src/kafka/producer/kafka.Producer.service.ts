import { Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { Producer } from 'kafkajs';
import { randomUUID } from 'crypto';
import { Types } from 'mongoose';
import { createKafkaClient } from '../config/kafka.client';

@Injectable()
export class ProducerService implements OnModuleInit, OnModuleDestroy {
  private readonly producer: Producer;
  private readonly logger = new Logger(ProducerService.name);
  private connectionRetryTimer?: NodeJS.Timeout;
  private connectionInProgress?: Promise<void>;
  private isConnected = false;
  private isShuttingDown = false;

  constructor() {
    this.producer = createKafkaClient().producer();
  }

  async onModuleInit() {
    await this.connect();
  }

  private async connect(): Promise<void> {
    if (this.isShuttingDown || this.isConnected) return;
    if (this.connectionInProgress) return this.connectionInProgress;

    this.connectionInProgress = (async () => {
      try {
        await this.producer.connect();
        this.isConnected = true;
        this.logger.log('Kafka producer connected.');
      } catch (error) {
        const details = error instanceof Error ? error.stack : String(error);
        this.logger.error('Kafka producer connection failed; retrying in 10 seconds.', details);
        this.scheduleConnectionRetry();
      }
    })();

    try {
      await this.connectionInProgress;
    } finally {
      this.connectionInProgress = undefined;
    }
  }

  private scheduleConnectionRetry() {
    if (this.isShuttingDown || this.connectionRetryTimer) return;

    this.connectionRetryTimer = setTimeout(() => {
      this.connectionRetryTimer = undefined;
      void this.connect();
    }, 10_000);
    this.connectionRetryTimer.unref?.();
  }

  async onModuleDestroy() {
    this.isShuttingDown = true;
    if (this.connectionRetryTimer) clearTimeout(this.connectionRetryTimer);
    this.connectionRetryTimer = undefined;

    await this.connectionInProgress;
    if (this.isConnected) {
      await this.producer.disconnect();
      this.isConnected = false;
    }
  }

  async sendMessage(topic: string, message: any) {
    try {
      if (message?.userId instanceof Types.ObjectId) {
        message.userId = message.userId.toString();
      }
      if (message?.ownerId instanceof Types.ObjectId) {
        message.ownerId = message.ownerId.toString();
      }

      await this.producer.send({
        topic,
        messages: [
          {
            key: message?.userId || randomUUID(),
            value: JSON.stringify(message),
          },
        ],
      });
      this.logger.debug(`Kafka message published to "${topic}".`);
    } catch (error) {
      const details = error instanceof Error ? error.stack : String(error);
      this.logger.error(`Failed to publish Kafka message to "${topic}".`, details);
    }
  }
}
