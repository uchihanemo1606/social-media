import { Kafka, logLevel } from 'kafkajs';

const SASL_MECHANISMS = ['plain', 'scram-sha-256', 'scram-sha-512'] as const;
type SaslMechanism = (typeof SASL_MECHANISMS)[number];

export function createKafkaClient(): Kafka {
  const brokerValue = process.env.KAFKA_BROKERS || process.env.KAFKA_BROKER;
  const brokers = brokerValue
    ?.split(',')
    .map((broker) => broker.trim())
    .filter(Boolean);

  if (!brokers?.length) {
    throw new Error('Set KAFKA_BROKER or KAFKA_BROKERS to an Aiven bootstrap host:port.');
  }

  if (brokers.some((broker) => /^[a-z][a-z\d+.-]*:\/\//i.test(broker))) {
    throw new Error('Kafka brokers must be host:port values, not a REST URL or service URI.');
  }

  const username = process.env.KAFKA_USERNAME?.trim();
  const password = process.env.KAFKA_PASSWORD;
  const configuredMechanism = process.env.KAFKA_SASL_MECHANISM?.trim();
  const hasSaslConfig = Boolean(username || password || configuredMechanism);

  if (hasSaslConfig && (!username || !password)) {
    throw new Error('Set both KAFKA_USERNAME and KAFKA_PASSWORD when using Kafka SASL.');
  }

  const sslSetting = process.env.KAFKA_SSL?.trim().toLowerCase();
  if (sslSetting && sslSetting !== 'true' && sslSetting !== 'false') {
    throw new Error('KAFKA_SSL must be set to true or false.');
  }

  if (hasSaslConfig && sslSetting === 'false') {
    throw new Error('Kafka SASL credentials require TLS; set KAFKA_SSL=true.');
  }

  const caCertificate = process.env.KAFKA_CA_CERT?.replace(/\\n/g, '\n').trim();
  const ssl = caCertificate ? { ca: [caCertificate] } : true;

  const commonOptions = {
    clientId: process.env.KAFKA_CLIENT_ID || 'doan4-backend',
    brokers,
    logLevel: logLevel.INFO,
    connectionTimeout: 10_000,
    retry: {
      initialRetryTime: 1_000,
      maxRetryTime: 30_000,
      retries: 8,
    },
  };

  if (!hasSaslConfig) {
    return new Kafka({ ...commonOptions, ssl: sslSetting === 'true' ? ssl : false });
  }

  if (!username || !password) {
    throw new Error('Set both KAFKA_USERNAME and KAFKA_PASSWORD when using Kafka SASL.');
  }

  const mechanismValue = (configuredMechanism || 'scram-sha-256').toLowerCase();
  if (!SASL_MECHANISMS.includes(mechanismValue as SaslMechanism)) {
    throw new Error(
      `Unsupported KAFKA_SASL_MECHANISM "${mechanismValue}". Use plain, scram-sha-256, or scram-sha-512.`,
    );
  }

  switch (mechanismValue as SaslMechanism) {
    case 'plain':
      return new Kafka({
        ...commonOptions,
        ssl,
        sasl: { mechanism: 'plain', username, password },
      });
    case 'scram-sha-256':
      return new Kafka({
        ...commonOptions,
        ssl,
        sasl: { mechanism: 'scram-sha-256', username, password },
      });
    case 'scram-sha-512':
      return new Kafka({
        ...commonOptions,
        ssl,
        sasl: { mechanism: 'scram-sha-512', username, password },
      });
  }
}
