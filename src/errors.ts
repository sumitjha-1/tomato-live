import type { FastifyError, FastifyReply, FastifyRequest } from 'fastify';
import { ZodError } from 'zod';

export class AppError extends Error {
  constructor(
    public readonly statusCode: number,
    public readonly code: string,
    message: string,
    public readonly details: unknown = null,
  ) {
    super(message);
    this.name = 'AppError';
  }
}

export function formatError(code: string, message: string, details: unknown = null) {
  return { error: { code, message, details } };
}

export function errorHandler(err: FastifyError | Error, req: FastifyRequest, reply: FastifyReply) {
  if (err instanceof AppError) {
    return reply.status(err.statusCode).send(formatError(err.code, err.message, err.details));
  }
  if (err instanceof ZodError) {
    return reply.status(400).send(formatError('VALIDATION_ERROR', 'Invalid request input', err.flatten()));
  }
  const fastifyErr = err as FastifyError;
  if (fastifyErr.validation) {
    return reply.status(400).send(formatError('VALIDATION_ERROR', fastifyErr.message, fastifyErr.validation));
  }
  if (typeof fastifyErr.statusCode === 'number' && fastifyErr.statusCode >= 400 && fastifyErr.statusCode < 500) {
    return reply
      .status(fastifyErr.statusCode)
      .send(formatError(fastifyErr.code || 'BAD_REQUEST', fastifyErr.message, null));
  }
  req.log.error({ err }, 'Unhandled internal error');
  return reply.status(500).send(formatError('INTERNAL_ERROR', 'Internal server error', null));
}
