import { Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { Consumer } from 'kafkajs';
import { NotificationService } from '../notification/notification.service';
import { KAFKA_GROUPS, KAFKA_TOPICS } from '../config/kafka.config';
import { createKafkaClient } from '../config/kafka.client';

interface ConsumerConfig {
  topic: string;
  groupId: string;
}

@Injectable()
export class ConsumerService implements OnModuleInit, OnModuleDestroy {
  private readonly kafka = createKafkaClient();
  private readonly consumers = new Map<string, Consumer>();
  private readonly retryTimers = new Map<string, NodeJS.Timeout>();
  private readonly logger = new Logger(ConsumerService.name);
  private isShuttingDown = false;

  constructor(private readonly notificationService: NotificationService) {}

  private async createConsumer(config: ConsumerConfig) {
    if (this.isShuttingDown || this.consumers.has(config.topic)) return;

    const consumer = this.kafka.consumer({ groupId: config.groupId });
    try {
      this.logger.log(`Connecting consumer for "${config.topic}" (${config.groupId}).`);
      await consumer.connect();
      await consumer.subscribe({ topic: config.topic, fromBeginning: false });

      await consumer.run({
        autoCommit: true,
        eachMessage: async ({ topic, message }) => {
          try {
            await this.notificationService.handleKafkaEvent(topic, message);
          } catch (error) {
            const details = error instanceof Error ? error.stack : String(error);
            this.logger.error(`Failed to process Kafka message from "${topic}".`, details);
            await consumer.pause([{ topic }]);
            const resumeTimer = setTimeout(() => {
              void consumer.resume([{ topic }]);
            }, 5_000);
            resumeTimer.unref?.();
          }
        },
      });

      this.consumers.set(config.topic, consumer);
      this.logger.log(`Kafka consumer connected for "${config.topic}".`);
    } catch (error) {
      const details = error instanceof Error ? error.stack : String(error);
      this.logger.error(`Kafka consumer failed for "${config.topic}"; retrying in 10 seconds.`, details);
      try {
        await consumer.disconnect();
      } catch {
        // The client may not have completed its connection.
      }
      this.scheduleRetry(config);
    }
  }

  private scheduleRetry(config: ConsumerConfig) {
    if (this.isShuttingDown || this.retryTimers.has(config.topic)) return;

    const timer = setTimeout(() => {
      this.retryTimers.delete(config.topic);
      void this.createConsumer(config);
    }, 10_000);
    timer.unref?.();
    this.retryTimers.set(config.topic, timer);
  }

  async onModuleInit() {
    const consumerConfigs: ConsumerConfig[] = [
      { topic: KAFKA_TOPICS.NOTIFICATION, groupId: KAFKA_GROUPS.NOTIFICATION },
      { topic: KAFKA_TOPICS.MYPOST, groupId: KAFKA_GROUPS.MYPOST },
      { topic: KAFKA_TOPICS.REPORT, groupId: KAFKA_GROUPS.REPORT },
    ];

    await Promise.all(consumerConfigs.map((config) => this.createConsumer(config)));
  }

  async onModuleDestroy() {
    this.isShuttingDown = true;
    for (const timer of this.retryTimers.values()) clearTimeout(timer);
    this.retryTimers.clear();

    await Promise.all(
      Array.from(this.consumers.values()).map((consumer) => consumer.disconnect()),
    );
    this.consumers.clear();
  }
}
