-- CreateEnum
CREATE TYPE "SagaStatus" AS ENUM (
    'INITIATED',
    'DEBIT_RESERVED',
    'CREDIT_PENDING',
    'CREDIT_CONFIRMED',
    'COMPLETED',
    'COMPENSATING',
    'COMPENSATED',
    'FAILED'
);

-- CreateEnum
CREATE TYPE "IdempotencyStatus" AS ENUM ('IN_PROGRESS', 'COMPLETED', 'FAILED');

-- CreateEnum
CREATE TYPE "OutboxStatus" AS ENUM ('PENDING', 'PUBLISHED', 'FAILED');

-- CreateTable
CREATE TABLE "User" (
    "id" UUID NOT NULL,
    "email" TEXT NOT NULL,
    "passwordHash" TEXT NOT NULL,
    "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "updatedAt" TIMESTAMP(3) NOT NULL,

    CONSTRAINT "User_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "IdempotencyRecord" (
    "id" UUID NOT NULL,
    "userId" UUID NOT NULL,
    "idempotencyKey" VARCHAR(128) NOT NULL,
    "requestHash" VARCHAR(64) NOT NULL,
    "operationType" VARCHAR(32) NOT NULL,
    "transactionId" UUID NOT NULL,
    "shardId" VARCHAR(64) NOT NULL,
    "isCrossShard" BOOLEAN NOT NULL DEFAULT false,
    "status" "IdempotencyStatus" NOT NULL DEFAULT 'IN_PROGRESS',
    "httpStatus" INTEGER,
    "responsePayload" JSONB,
    "leaseExpiresAt" TIMESTAMP(3) NOT NULL,
    "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "updatedAt" TIMESTAMP(3) NOT NULL,

    CONSTRAINT "IdempotencyRecord_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "TransferSaga" (
    "id" UUID NOT NULL,
    "userId" UUID NOT NULL,
    "idempotencyKey" VARCHAR(128) NOT NULL,
    "requestHash" VARCHAR(64) NOT NULL,
    "sourceWalletId" UUID NOT NULL,
    "destinationWalletId" UUID NOT NULL,
    "sourceShard" VARCHAR(64) NOT NULL,
    "destinationShard" VARCHAR(64) NOT NULL,
    "amount" BIGINT NOT NULL,
    "currency" VARCHAR(3) NOT NULL DEFAULT 'INR',
    "status" "SagaStatus" NOT NULL DEFAULT 'INITIATED',
    "sourceReserveTxId" UUID,
    "destinationCreditTxId" UUID,
    "sourceSettleTxId" UUID,
    "compensationTxId" UUID,
    "retryCount" INTEGER NOT NULL DEFAULT 0,
    "maxRetries" INTEGER NOT NULL DEFAULT 5,
    "nextRetryAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "lockedUntil" TIMESTAMP(3),
    "lastError" TEXT,
    "version" INTEGER NOT NULL DEFAULT 1,
    "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "updatedAt" TIMESTAMP(3) NOT NULL,
    "completedAt" TIMESTAMP(3),

    CONSTRAINT "TransferSaga_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "SagaStepLog" (
    "id" UUID NOT NULL,
    "sagaId" UUID NOT NULL,
    "fromStatus" "SagaStatus",
    "toStatus" "SagaStatus" NOT NULL,
    "detail" TEXT,
    "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT "SagaStepLog_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "OutboxEvent" (
    "id" UUID NOT NULL,
    "aggregateType" VARCHAR(64) NOT NULL,
    "aggregateId" UUID NOT NULL,
    "eventType" VARCHAR(64) NOT NULL,
    "sequence" INTEGER NOT NULL DEFAULT 1,
    "payload" JSONB NOT NULL,
    "status" "OutboxStatus" NOT NULL DEFAULT 'PENDING',
    "attempts" INTEGER NOT NULL DEFAULT 0,
    "nextAttemptAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "publishedAt" TIMESTAMP(3),
    "lastError" TEXT,
    "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT "OutboxEvent_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "ProcessedEvent" (
    "consumerName" VARCHAR(64) NOT NULL,
    "eventId" UUID NOT NULL,
    "aggregateId" UUID NOT NULL,
    "eventType" VARCHAR(64) NOT NULL,
    "sequence" INTEGER NOT NULL DEFAULT 1,
    "processedAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT "ProcessedEvent_pkey" PRIMARY KEY ("consumerName","eventId")
);

-- CreateTable
CREATE TABLE "TransferProjection" (
    "sagaId" UUID NOT NULL,
    "lastSequence" INTEGER NOT NULL DEFAULT 0,
    "lastStatus" VARCHAR(32) NOT NULL,
    "amount" BIGINT NOT NULL,
    "eventCount" INTEGER NOT NULL DEFAULT 0,
    "updatedAt" TIMESTAMP(3) NOT NULL,

    CONSTRAINT "TransferProjection_pkey" PRIMARY KEY ("sagaId")
);

-- CreateIndex
CREATE UNIQUE INDEX "User_email_key" ON "User"("email");

-- CreateIndex
CREATE UNIQUE INDEX "IdempotencyRecord_transactionId_key" ON "IdempotencyRecord"("transactionId");

-- CreateIndex
CREATE INDEX "IdempotencyRecord_status_leaseExpiresAt_idx" ON "IdempotencyRecord"("status", "leaseExpiresAt");

-- CreateIndex
CREATE UNIQUE INDEX "IdempotencyRecord_userId_idempotencyKey_key" ON "IdempotencyRecord"("userId", "idempotencyKey");

-- CreateIndex
CREATE INDEX "TransferSaga_status_nextRetryAt_idx" ON "TransferSaga"("status", "nextRetryAt");

-- CreateIndex
CREATE INDEX "TransferSaga_sourceWalletId_createdAt_idx" ON "TransferSaga"("sourceWalletId", "createdAt");

-- CreateIndex
CREATE INDEX "TransferSaga_destinationWalletId_createdAt_idx" ON "TransferSaga"("destinationWalletId", "createdAt");

-- CreateIndex
CREATE UNIQUE INDEX "TransferSaga_userId_idempotencyKey_key" ON "TransferSaga"("userId", "idempotencyKey");

-- CreateIndex
CREATE INDEX "SagaStepLog_sagaId_createdAt_idx" ON "SagaStepLog"("sagaId", "createdAt");

-- CreateIndex
CREATE INDEX "OutboxEvent_status_nextAttemptAt_idx" ON "OutboxEvent"("status", "nextAttemptAt");

-- CreateIndex
CREATE INDEX "OutboxEvent_aggregateId_createdAt_idx" ON "OutboxEvent"("aggregateId", "createdAt");

-- CreateIndex
CREATE INDEX "ProcessedEvent_aggregateId_processedAt_idx" ON "ProcessedEvent"("aggregateId", "processedAt");

-- AddForeignKey
ALTER TABLE "IdempotencyRecord" ADD CONSTRAINT "IdempotencyRecord_userId_fkey" FOREIGN KEY ("userId") REFERENCES "User"("id") ON DELETE RESTRICT ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE "TransferSaga" ADD CONSTRAINT "TransferSaga_userId_fkey" FOREIGN KEY ("userId") REFERENCES "User"("id") ON DELETE RESTRICT ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE "SagaStepLog" ADD CONSTRAINT "SagaStepLog_sagaId_fkey" FOREIGN KEY ("sagaId") REFERENCES "TransferSaga"("id") ON DELETE CASCADE ON UPDATE CASCADE;

-- Constraints
ALTER TABLE "TransferSaga" ADD CONSTRAINT "TransferSaga_amount_positive" CHECK ("amount" > 0);
ALTER TABLE "TransferSaga" ADD CONSTRAINT "TransferSaga_different_wallets" CHECK ("sourceWalletId" <> "destinationWalletId");
