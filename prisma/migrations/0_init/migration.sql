-- CreateTable
CREATE TABLE `video_jobs` (
    `id` VARCHAR(191) NOT NULL,
    `idempotency_key` VARCHAR(191) NOT NULL,
    `request_fingerprint` CHAR(64) NOT NULL,
    `tenant_id` VARCHAR(64) NOT NULL DEFAULT 'default',
    `review_required` BOOLEAN NOT NULL DEFAULT false,
    `status` ENUM('QUEUED', 'RUNNING', 'WAITING_REVIEW', 'COMPLETED', 'DEAD_LETTER', 'CANCELLED') NOT NULL DEFAULT 'QUEUED',
    `current_step` ENUM('ANALYZE', 'PLAN', 'REVIEW', 'RENDER', 'PUBLISH', 'NOTIFY') NULL,
    `priority` INTEGER NOT NULL DEFAULT 0,
    `source_url` VARCHAR(2048) NOT NULL,
    `title` VARCHAR(512) NOT NULL,
    `options` JSON NULL,
    `callback_url` VARCHAR(2048) NULL,
    `simulate` JSON NULL,
    `result` JSON NULL,
    `created_at` DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    `updated_at` DATETIME(3) NOT NULL,
    `completed_at` DATETIME(3) NULL,

    UNIQUE INDEX `video_jobs_idempotency_key_key`(`idempotency_key`),
    INDEX `video_jobs_status_created_at_idx`(`status`, `created_at`),
    INDEX `video_jobs_tenant_id_status_idx`(`tenant_id`, `status`),
    PRIMARY KEY (`id`)
) DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

-- CreateTable
CREATE TABLE `video_job_steps` (
    `id` VARCHAR(191) NOT NULL,
    `job_id` VARCHAR(191) NOT NULL,
    `name` ENUM('ANALYZE', 'PLAN', 'REVIEW', 'RENDER', 'PUBLISH', 'NOTIFY') NOT NULL,
    `seq` INTEGER NOT NULL,
    `status` ENUM('PENDING', 'QUEUED', 'RUNNING', 'WAITING_CALLBACK', 'WAITING_REVIEW', 'COMPLETED', 'DEAD_LETTER', 'CANCELLED') NOT NULL DEFAULT 'PENDING',
    `attempt` INTEGER NOT NULL DEFAULT 0,
    `max_attempts` INTEGER NOT NULL,
    `epoch` INTEGER NOT NULL DEFAULT 1,
    `claimed_by` VARCHAR(191) NULL,
    `claimed_until` DATETIME(3) NULL,
    `available_at` DATETIME(3) NULL,
    `failure_class` ENUM('TRANSIENT', 'HANG', 'PERMANENT') NULL,
    `last_error` TEXT NULL,
    `external_request_id` VARCHAR(191) NULL,
    `output` JSON NULL,
    `started_at` DATETIME(3) NULL,
    `finished_at` DATETIME(3) NULL,
    `created_at` DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    `updated_at` DATETIME(3) NOT NULL,

    INDEX `video_job_steps_status_available_at_idx`(`status`, `available_at`),
    INDEX `video_job_steps_status_updated_at_idx`(`status`, `updated_at`),
    INDEX `video_job_steps_external_request_id_idx`(`external_request_id`),
    UNIQUE INDEX `video_job_steps_job_id_name_key`(`job_id`, `name`),
    PRIMARY KEY (`id`)
) DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

-- CreateTable
CREATE TABLE `step_attempts` (
    `id` BIGINT NOT NULL AUTO_INCREMENT,
    `step_id` VARCHAR(191) NOT NULL,
    `attempt` INTEGER NOT NULL,
    `epoch` INTEGER NOT NULL,
    `worker_id` VARCHAR(191) NOT NULL,
    `started_at` DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    `finished_at` DATETIME(3) NULL,
    `outcome` ENUM('COMPLETED', 'TRANSIENT', 'HANG', 'PERMANENT', 'CANCELLED', 'RATE_LIMITED') NULL,
    `error` TEXT NULL,
    `cost_cents` INTEGER NOT NULL DEFAULT 0,

    INDEX `step_attempts_step_id_idx`(`step_id`),
    PRIMARY KEY (`id`)
) DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

-- CreateTable
CREATE TABLE `callback_events` (
    `id` VARCHAR(191) NOT NULL,
    `provider_request_id` VARCHAR(191) NOT NULL,
    `payload` JSON NOT NULL,
    `received_at` DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    `applied_at` DATETIME(3) NULL,

    UNIQUE INDEX `callback_events_provider_request_id_key`(`provider_request_id`),
    PRIMARY KEY (`id`)
) DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

-- CreateTable
CREATE TABLE `platform_posts` (
    `id` VARCHAR(191) NOT NULL,
    `job_id` VARCHAR(191) NOT NULL,
    `platform` VARCHAR(64) NOT NULL,
    `platform_post_id` VARCHAR(191) NOT NULL,
    `created_at` DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),

    UNIQUE INDEX `platform_posts_platform_post_id_key`(`platform_post_id`),
    UNIQUE INDEX `platform_posts_job_id_platform_key`(`job_id`, `platform`),
    PRIMARY KEY (`id`)
) DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

-- CreateTable
CREATE TABLE `review_decisions` (
    `id` VARCHAR(191) NOT NULL,
    `job_id` VARCHAR(191) NOT NULL,
    `decision` ENUM('APPROVED', 'REJECTED') NOT NULL,
    `plan` JSON NULL,
    `previous_plan` JSON NULL,
    `note` VARCHAR(512) NULL,
    `created_at` DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),

    INDEX `review_decisions_job_id_idx`(`job_id`),
    PRIMARY KEY (`id`)
) DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

-- AddForeignKey
ALTER TABLE `video_job_steps` ADD CONSTRAINT `video_job_steps_job_id_fkey` FOREIGN KEY (`job_id`) REFERENCES `video_jobs`(`id`) ON DELETE CASCADE ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE `step_attempts` ADD CONSTRAINT `step_attempts_step_id_fkey` FOREIGN KEY (`step_id`) REFERENCES `video_job_steps`(`id`) ON DELETE CASCADE ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE `platform_posts` ADD CONSTRAINT `platform_posts_job_id_fkey` FOREIGN KEY (`job_id`) REFERENCES `video_jobs`(`id`) ON DELETE CASCADE ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE `review_decisions` ADD CONSTRAINT `review_decisions_job_id_fkey` FOREIGN KEY (`job_id`) REFERENCES `video_jobs`(`id`) ON DELETE CASCADE ON UPDATE CASCADE;

