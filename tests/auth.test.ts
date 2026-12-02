import {
  afterAll,
  afterEach,
  beforeAll,
  beforeEach,
  describe,
  expect,
  it,
} from "vitest";
import { randomUUID } from "node:crypto";
import { createTestContext } from "./helpers/test-cluster.js";

const { cluster, redis, app } = createTestContext();

let email = "";
const password = "WalletPass123!";

async function registerUser() {
  return app.inject({
    method: "POST",
    url: "/api/auth/register",
    payload: { email, password },
  });
}

describe("Authentication API", () => {
  beforeAll(async () => {
    await cluster.connectAll();
    await redis.connect().catch(() => {});
    await app.ready();
  });

  beforeEach(() => {
    email = `test-${randomUUID()}@example.com`;
  });

  afterEach(async () => {
    await cluster.coord.user.deleteMany({
      where: { email },
    });
  });

  afterAll(async () => {
    await app.close();
    await redis.disconnect();
    await cluster.disconnectAll();
  });

  it("registers a user without exposing the password hash", async () => {
    const response = await registerUser();
    const body = response.json();

    expect(response.statusCode).toBe(201);
    expect(body.user.email).toBe(email);
    expect(body.user.id).toBeDefined();
    expect(body.user.passwordHash).toBeUndefined();
  });

  it("rejects duplicate email registration", async () => {
    const first = await registerUser();
    const second = await registerUser();

    expect(first.statusCode).toBe(201);
    expect(second.statusCode).toBe(409);
  });

  it("rejects invalid registration data", async () => {
    const response = await app.inject({
      method: "POST",
      url: "/api/auth/register",
      payload: {
        email: "not-an-email",
        password: "short",
      },
    });

    expect(response.statusCode).toBe(400);
  });

  it("logs in and returns a valid access token", async () => {
    await registerUser();

    const response = await app.inject({
      method: "POST",
      url: "/api/auth/login",
      payload: { email, password },
    });

    expect(response.statusCode).toBe(200);

    const body = response.json();

    expect(body.accessToken).toBeDefined();
    expect(body.tokenType).toBe("Bearer");
    expect(body.expiresIn).toBe(900);
    expect(body.user.email).toBe(email);
  });

  it("rejects an incorrect password", async () => {
    await registerUser();

    const response = await app.inject({
      method: "POST",
      url: "/api/auth/login",
      payload: {
        email,
        password: "IncorrectPass123!",
      },
    });

    expect(response.statusCode).toBe(401);
  });

  it("protects the profile endpoint", async () => {
    const response = await app.inject({
      method: "GET",
      url: "/api/auth/me",
    });

    expect(response.statusCode).toBe(401);
  });

  it("returns the profile for a valid token", async () => {
    await registerUser();

    const login = await app.inject({
      method: "POST",
      url: "/api/auth/login",
      payload: { email, password },
    });

    const { accessToken } = login.json();

    const response = await app.inject({
      method: "GET",
      url: "/api/auth/me",
      headers: {
        authorization: `Bearer ${accessToken}`,
      },
    });

    expect(response.statusCode).toBe(200);
    expect(response.json().user.email).toBe(email);
  });
});
