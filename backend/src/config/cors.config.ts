export const getAllowedOrigins = (): string[] =>
  (process.env.CLIENT_URL ?? '')
    .split(',')
    .map((origin) => origin.trim().replace(/\/+$/, ''))
    .filter(Boolean);