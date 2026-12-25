import type { FastifyRequest } from 'fastify';
import jwt from 'jsonwebtoken';
import { AppError } from './errors.js';

export type Role = 'customer' | 'restaurant' | 'rider' | 'admin';

export interface Actor {
  id: string;
  role: Role;
}

declare module 'fastify' {
  interface FastifyRequest {
    actor?: Actor;
  }
}

export function signToken(actor: Actor, secret: string, expiresIn: string | number = '24h'): string {
  return jwt.sign({ role: actor.role }, secret, {
    subject: actor.id,
    expiresIn: expiresIn as jwt.SignOptions['expiresIn'],
  });
}

export function verifyToken(token: string, secret: string): Actor {
  try {
    const payload = jwt.verify(token, secret) as jwt.JwtPayload;
    if (!payload.sub || !payload.role) {
      throw new AppError(401, 'UNAUTHORIZED', 'Invalid token payload');
    }
    const role = String(payload.role) as Role;
    if (!['customer', 'restaurant', 'rider', 'admin'].includes(role)) {
      throw new AppError(401, 'UNAUTHORIZED', 'Invalid actor role');
    }
    return { id: String(payload.sub), role };
  } catch (err) {
    if (err instanceof AppError) throw err;
    throw new AppError(401, 'UNAUTHORIZED', 'Invalid or expired token');
  }
}

export function extractToken(req: FastifyRequest): string | null {
  const header = req.headers.authorization;
  if (header && header.startsWith('Bearer ')) {
    return header.slice(7).trim();
  }
  const query = req.query as Record<string, unknown> | undefined;
  if (query && typeof query.token === 'string' && query.token.length > 0) {
    return query.token;
  }
  return null;
}

export function createAuthHook(secret: string, allowedRoles?: Role[]) {
  return async (req: FastifyRequest) => {
    const token = extractToken(req);
    if (!token) {
      throw new AppError(401, 'UNAUTHORIZED', 'Missing authentication token');
    }
    const actor = verifyToken(token, secret);
    if (allowedRoles && !allowedRoles.includes(actor.role)) {
      throw new AppError(403, 'FORBIDDEN', 'Role not permitted for this action', {
        required: allowedRoles,
        actual: actor.role,
      });
    }
    req.actor = actor;
  };
}

export function requireActor(req: FastifyRequest): Actor {
  if (!req.actor) {
    throw new AppError(401, 'UNAUTHORIZED', 'Authentication required');
  }
  return req.actor;
}

export function requireOwnerOrAdmin(actor: Actor, ownerId: string, resource = 'resource') {
  if (actor.role === 'admin') return;
  if (actor.id !== ownerId) {
    throw new AppError(403, 'FORBIDDEN', `You do not own this ${resource}`);
  }
}
