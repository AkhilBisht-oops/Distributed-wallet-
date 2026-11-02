
import type { FastifyPluginAsync, preHandlerHookHandler } from "fastify";
import { Prisma, type PrismaClient } from "@prisma/client";
import bcrypt from "bcryptjs";
import { z } from "zod";

const registerSchema = z.object({
  email: z.string().trim().toLowerCase().email().max(254),
  password: z.string().min(8).max(72),
}).strict();

const loginSchema = z.object({
  email: z.string().trim().toLowerCase().email().max(254),
  password: z.string().min(1).max(72),
}).strict();

type AuthOptions = {
  prisma: PrismaClient;
};

export const authRoutes: FastifyPluginAsync<AuthOptions> =
  async (app, { prisma }) => {
    const authenticate: preHandlerHookHandler =
      async (request, reply) => {
        try {
          await request.jwtVerify();
        } catch {
          return reply.code(401).send({
            error: "Unauthorized",
            message: "Missing or invalid access token",
          });
        }
      };

    // POST /api/auth/register
    app.post("/register", async (request, reply) => {
      const parsed = registerSchema.safeParse(request.body);

      if (!parsed.success) {
        return reply.code(400).send({
          error: "ValidationError",
          details: parsed.error.flatten(),
        });
      }

      const { email, password } = parsed.data;

      // bcrypt only processes up to 72 bytes of a password.
      if (Buffer.byteLength(password, "utf8") > 72) {
        return reply.code(400).send({
          error: "ValidationError",
          message: "Password must not exceed 72 UTF-8 bytes",
        });
      }

      try {
        const existingUser = await prisma.user.findUnique({
          where: { email },
        });

        if (existingUser) {
          return reply.code(409).send({
            error: "Conflict",
            message: "An account with this email already exists",
          });
        }

        const passwordHash = await bcrypt.hash(password, 12);

        const user = await prisma.user.create({
          data: {
            email,
            passwordHash,
          },
          select: {
            id: true,
            email: true,
            createdAt: true,
          },
        });

        return reply.code(201).send({
          message: "Registration successful",
          user,
        });
      } catch (error) {
        // Handles two simultaneous registrations for the same email.
        if (
          error instanceof Prisma.PrismaClientKnownRequestError &&
          error.code === "P2002"
        ) {
          return reply.code(409).send({
            error: "Conflict",
            message: "An account with this email already exists",
          });
        }

        request.log.error(
          { err: error },
          "User registration failed",
        );

        return reply.code(500).send({
          error: "InternalServerError",
          message: "Unable to register user",
        });
      }
    });

    // POST /api/auth/login
    app.post("/login", async (request, reply) => {
      const parsed = loginSchema.safeParse(request.body);

      if (!parsed.success) {
        return reply.code(400).send({
          error: "ValidationError",
          details: parsed.error.flatten(),
        });
      }

      const { email, password } = parsed.data;

      if (Buffer.byteLength(password, "utf8") > 72) {
        return reply.code(401).send({
          error: "Unauthorized",
          message: "Invalid email or password",
        });
      }

      try {
        const user = await prisma.user.findUnique({
          where: { email },
        });

        if (!user) {
          return reply.code(401).send({
            error: "Unauthorized",
            message: "Invalid email or password",
          });
        }

        const passwordMatches = await bcrypt.compare(
          password,
          user.passwordHash,
        );

        if (!passwordMatches) {
          return reply.code(401).send({
            error: "Unauthorized",
            message: "Invalid email or password",
          });
        }

        const accessToken = app.jwt.sign(
          {
            sub: user.id,
            email: user.email,
          },
          {
            expiresIn: "15m",
          },
        );

        return reply.code(200).send({
          message: "Login successful",
          accessToken,
          tokenType: "Bearer",
          expiresIn: 900,
          user: {
            id: user.id,
            email: user.email,
          },
        });
      } catch (error) {
        request.log.error(
          { err: error },
          "User login failed",
        );

        return reply.code(500).send({
          error: "InternalServerError",
          message: "Unable to log in",
        });
      }
    });

    // GET /api/auth/me — protected endpoint
    app.get(
      "/me",
      { preHandler: authenticate },
      async (request, reply) => {
        const tokenUser = request.user as { sub: string };

        const user = await prisma.user.findUnique({
          where: { id: tokenUser.sub },
          select: {
            id: true,
            email: true,
            createdAt: true,
          },
        });

        if (!user) {
          return reply.code(401).send({
            error: "Unauthorized",
            message: "User account no longer exists",
          });
        }

        return reply.send({ user });
      },
    );
  };
