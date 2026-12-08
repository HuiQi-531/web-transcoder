# Web Transcoder

Web Transcoder is a serverless, queue-based video transcoding service on AWS. You drop an MP4, MOV or WebM file (up to 100 MB) on a static web page, and the upload finishes as soon as the file is stored. A containerised FFmpeg worker then encodes the video in the background to an H.264/AAC MP4 that starts playing before it has fully downloaded. Fargate workers scale from **0 to 2** tasks based on how many jobs are waiting in the queue, so nothing runs (and nothing is billed for compute) while the queue is empty. Repeat uploads of the same file reuse the existing result instead of encoding it again, and every source file, output file and job record is deleted about two hours after the encode.

**Author:** Hui Qi Ang · Built for QUT CAB432 Cloud Computing (2026)

## Architecture

```mermaid
flowchart LR
    B[Browser<br/>static page in S3] -- "1. POST /jobs (SHA-256 hash)" --> API[API Gateway HTTP API<br/>+ API Lambda]
    API -- "2. presigned PUT URL" --> B
    B -- "3. upload video" --> IN[(S3 input<br/>private)]
    B -- "4. POST /jobs/id/enqueue" --> API
    API -- "job + content hash" --> DDB[(DynamoDB jobs<br/>GSI contentHash-index)]
    API -- "enqueue" --> Q[[SQS jobs queue]]
    Q -- "after 3 receives" --> DLQ[[SQS dead-letter queue]]
    Q -- "queue depth" --> AS[Target tracking<br/>visible messages, target 0.5<br/>min 0, max 2]
    AS -- "desired count" --> W[ECS Fargate workers<br/>FFmpeg, 1 vCPU, 2 GB]
    Q -- "pull" --> W
    IN -- "read input" --> W
    W -- "write H.264 output" --> OUT[(S3 output<br/>private)]
    W -- "update status" --> DDB
    API -- "status + presigned GET URL" --> B
    B -- "download" --> OUT
    SCH[EventBridge Scheduler<br/>every 15 min] -- invoke --> CL[Cleanup Lambda]
    CL -- "delete expired files and rows" --> IN
    CL --> OUT
    CL --> DDB
```

## Features

- **Asynchronous upload:** the browser uploads straight to S3 with a presigned PUT URL, so video bytes never pass through the API.
- **Status polling:** the page polls `GET /jobs/{id}` every 5 seconds and shows Hash → Upload → Queue → Transcode → Ready.
- **Content-hash deduplication:** the browser computes a SHA-256 hash of the file. A ready, unexpired job with the same hash is returned straight away, and a job already in progress is joined instead of queued twice.
- **Scale to zero:** workers scale from 0 to 2 Fargate tasks on the number of visible SQS messages. Task scale-in protection stops ECS from stopping a task in the middle of an encode.
- **Retries and dead-letter queue:** a failed encode becomes visible again after the 15-minute visibility timeout. After three receives, the job is marked `FAILED` and the message moves to the dead-letter queue.
- **Automatic cleanup:** a scheduled Lambda deletes expired input and output objects and job rows. S3 lifecycle rules expire objects after one day as a safety net.
- **Private by default:** the input and output buckets block public access. Downloads use short-lived presigned GET URLs (15 minutes).

## Tech stack

| Layer | Technology |
|---|---|
| Front end | Static HTML/CSS/JavaScript, [js-sha256](https://github.com/emn178/js-sha256) fallback for HTTP pages, hosted in an S3 website bucket |
| API | Amazon API Gateway HTTP API + AWS Lambda (Node.js 22, AWS SDK v3) |
| Storage | Amazon S3 (private input and output buckets) |
| Job state | Amazon DynamoDB (on-demand) with a `contentHash-index` GSI |
| Queue | Amazon SQS with a dead-letter queue (`maxReceiveCount: 3`) |
| Workers | Amazon ECS on AWS Fargate, Docker image with FFmpeg (`libx264`, `veryfast`, CRF 23, AAC, `+faststart`) |
| Scaling | Application Auto Scaling target tracking on `ApproximateNumberOfMessagesVisible` |
| Cleanup | EventBridge Scheduler → AWS Lambda |
| Infrastructure | AWS CloudFormation ([infra/template.yml](infra/template.yml)) |

## Repository layout

```
infra/template.yml      CloudFormation template for all AWS resources
services/api/           API Lambda: create job, presigned upload, enqueue, status
services/worker/        Fargate FFmpeg worker (Dockerfile + worker.mjs)
services/cleanup/       Scheduled cleanup Lambda
web/                    Static upload page (config.js points at the API)
docs/screenshots/       UI screenshots and diagrams from the project report
```

## How it works

**Job lifecycle:** `PENDING` → `QUEUED` → `RUNNING` → `READY`. A failed job becomes `FAILED`, and a ready job past its `expiresAt` is returned as `EXPIRED`.

**Scaling.** A target tracking policy watches the **Maximum** of the SQS metric `ApproximateNumberOfMessagesVisible`, with a target of **0.5**, a minimum of 0 and a maximum of 2 tasks (60 s scale-out and 180 s scale-in cooldowns). The usual "backlog per task" metric divides by the running task count, which is undefined at zero tasks and needs Container Insights. The policy therefore tracks the raw visible-message count. The target is 0.5 because the high alarm uses a strict greater-than test: with a target of 1, a single waiting job never started a worker.

**Deduplication.** `POST /jobs` first checks an in-memory map in the Lambda, then the `contentHash-index` GSI. A ready, unexpired match returns its download URL as a cache hit, with no upload and no encode. A match that is still pending, queued or running returns that job, so the page waits for it.

**Cleanup.** EventBridge Scheduler runs the cleanup Lambda every 15 minutes. It deletes the input object, output object and job row of jobs whose `expiresAt` has passed, or that were created more than two hours ago and are not `QUEUED` or `RUNNING`.

## Cost (Sydney, October 2026 list prices, no free tier)

Estimates from the project report for one month. The "burst" month assumes one burst of 50 concurrent users on each of 22 weekdays, with 2 minutes of worker time per video.

| Service | Idle month | 22 weekday bursts | Basis |
|---|---:|---:|---|
| Fargate | US$0.00 | US$2.18 | 44 tasks × 50 min at 1 vCPU, 2 GB |
| Data transfer out | US$0.00 | US$2.51 | 22 GB at US$0.114/GB |
| API Gateway (HTTP API) | under US$0.01 | US$0.47 | 365,000 requests, mostly 5-second status polls |
| Lambda | under US$0.01 | US$0.37 | 365,000 requests at 200 ms, 256 MB, plus cleanup |
| CloudWatch | US$0.20 | US$0.27 | Two target-tracking alarms and 0.1 GB of logs |
| VPC public IPv4 | US$0.00 | US$0.19 | About 37 address-hours while tasks run |
| ECR | US$0.05 | US$0.05 | 0.5 GB worker image |
| DynamoDB, S3, SQS, EventBridge | under US$0.05 | US$0.06 | Small table, objects kept 2 hours |
| **Total** | **about US$0.30** | **US$6.10** | Fargate and egress are about 77% of the burst month |

Two tasks running for every hour of a month would cost about **US$86** (US$0.0592 per task-hour). That is the ceiling, and normal use is far below it.

## Deploy

Prerequisites: the AWS CLI (configured), Docker, Node.js 22 and npm.

1. **Build and push the worker image**
   ```bash
   aws ecr create-repository --repository-name web-transcoder-worker
   ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
   REGISTRY=$ACCOUNT.dkr.ecr.ap-southeast-2.amazonaws.com
   aws ecr get-login-password | docker login --username AWS --password-stdin $REGISTRY
   docker build -t $REGISTRY/web-transcoder-worker:latest services/worker
   docker push $REGISTRY/web-transcoder-worker:latest
   ```

2. **Create the stack**
   ```bash
   aws cloudformation deploy \
     --stack-name web-transcoder \
     --template-file infra/template.yml \
     --capabilities CAPABILITY_IAM \
     --parameter-overrides \
       ProjectName=web-transcoder \
       WorkerImageUri=$REGISTRY/web-transcoder-worker:latest \
       VpcId=vpc-xxxxxxxx \
       SubnetIds=subnet-aaaaaaaa,subnet-bbbbbbbb
   ```

   | Parameter | Required | Default | Purpose |
   |---|---|---|---|
   | `ProjectName` | no | `web-transcoder` | Prefix for resource names |
   | `WorkerImageUri` | yes | – | ECR image for the FFmpeg worker |
   | `VpcId` | yes | – | VPC for worker tasks |
   | `SubnetIds` | yes | – | Public subnets (tasks get a public IP, so no NAT gateway is needed) |
   | `AllowedOrigin` | no | `*` | Browser origin allowed by API and S3 CORS |
   | `TtlSeconds` | no | `7200` | Retention of finished videos and job rows |
   | `MaxWorkers` | no | `2` | Maximum worker tasks |
   | `ScalingTarget` | no | `0.5` | Target for visible queue messages |
   | `CleanupInterval` | no | `rate(15 minutes)` | Cleanup schedule |

3. **Upload the Lambda code** (the template ships with placeholder handlers)
   ```bash
   cd services/api && npm ci --omit=dev && python3 -c "import shutil; shutil.make_archive('../api', 'zip', '.')" && cd ../..
   cd services/cleanup && npm ci --omit=dev && python3 -c "import shutil; shutil.make_archive('../cleanup', 'zip', '.')" && cd ../..
   aws lambda update-function-code --function-name web-transcoder-api --zip-file fileb://services/api.zip
   aws lambda update-function-code --function-name web-transcoder-cleanup --zip-file fileb://services/cleanup.zip
   ```

4. **Publish the web page.** Copy the stack outputs, set `apiBase` in [web/config.js](web/config.js) to `ApiEndpoint`, then upload:
   ```bash
   aws s3 sync web/ s3://<WebBucketName>/
   ```
   Open `WebsiteUrl`. To lock CORS down, redeploy with `AllowedOrigin` set to that website origin.

## Screenshots

| Before upload | Queued | Ready |
|---|---|---|
| ![Page before upload](docs/screenshots/01-page-before-upload.png) | ![Job queued](docs/screenshots/02-job-queued.png) | ![Job ready](docs/screenshots/03-job-ready.png) |

![Vendor-neutral architecture](docs/screenshots/04-vendor-agnostic-architecture.png)

![Request sequence](docs/screenshots/06-sequence-diagram.png)

## What I'd do next

- **CDN:** put CloudFront in front of the private output bucket (origin access control, stable URLs). The worker already writes `Cache-Control: public, max-age=7200`, so repeat downloads would be served from the edge.
- **Authentication:** add user accounts or API keys (for example Amazon Cognito) and per-user job ownership, since the page is currently public.
- **Scaling and recovery:** include in-flight messages in the scale-in signal, and put a time limit on `RUNNING` rows so a worker that dies after the third receive can't leave a job looking active.

## Licence

[MIT](LICENSE) © 2026 Hui Qi Ang. The vendored `web/sha256.min.js` is js-sha256, © Chen, Yi-Cyuan, MIT.
