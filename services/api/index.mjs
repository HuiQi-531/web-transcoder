import { randomUUID } from "node:crypto";
import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { GetCommand, PutCommand, QueryCommand, UpdateCommand } from "@aws-sdk/lib-dynamodb";
import { DynamoDBDocumentClient } from "@aws-sdk/lib-dynamodb";
import { GetObjectCommand, HeadObjectCommand, PutObjectCommand, S3Client } from "@aws-sdk/client-s3";
import { getSignedUrl } from "@aws-sdk/s3-request-presigner";
import { SendMessageCommand, SQSClient } from "@aws-sdk/client-sqs";

const region = process.env.AWS_REGION || "ap-southeast-2";
const jobsTable = process.env.JOBS_TABLE;
const hashIndex = process.env.CONTENT_HASH_INDEX || "contentHash-index";
const inputBucket = process.env.INPUT_BUCKET;
const outputBucket = process.env.OUTPUT_BUCKET;
const queueUrl = process.env.QUEUE_URL;
const cloudFrontDomain = process.env.CLOUDFRONT_DOMAIN || "";
const memoryCache = new Map();
const maxBytes = 100 * 1024 * 1024;
const allowedTypes = new Set(["video/mp4", "video/quicktime", "video/webm"]);

const ddb = DynamoDBDocumentClient.from(new DynamoDBClient({ region }));
const s3 = new S3Client({
  region,
  requestChecksumCalculation: "WHEN_REQUIRED",
  responseChecksumValidation: "WHEN_REQUIRED",
});
const sqs = new SQSClient({ region });

export async function handler(event) {
  try {
    const method = event.requestContext?.http?.method;
    const route = event.routeKey || `${method} ${event.rawPath}`;
    if (method === "OPTIONS") return respond(204, "");
    if (route === "POST /jobs") return await createJob(readJson(event));
    if (route === "POST /jobs/{id}/enqueue") return await enqueueJob(event.pathParameters.id);
    if (route === "GET /jobs/{id}") return await getJob(event.pathParameters.id);
    return respond(404, { error: "Not found" });
  } catch (error) {
    console.error(error);
    const status = error.statusCode || 500;
    return respond(status, { error: error.message || "Request failed" });
  }
}

async function createJob(body) {
  const fileName = sanitizeName(body.fileName);
  const contentType = String(body.contentType || "");
  const contentHash = String(body.contentHash || "").toLowerCase();
  const size = Number(body.size);
  if (!/^[a-f0-9]{64}$/.test(contentHash)) fail(400, "A SHA-256 content hash is required.");
  if (!allowedTypes.has(contentType)) fail(400, "Use an MP4, MOV, or WebM file.");
  if (!Number.isInteger(size) || size < 1 || size > maxBytes) fail(400, "Videos must be 100 MB or smaller.");

  const existing = await findReusableJob(contentHash);
  if (existing?.status === "READY") {
    return respond(200, { ...(await publicJob(existing)), cacheHit: true });
  }
  if (existing && ["PENDING", "QUEUED", "RUNNING"].includes(existing.status)) {
    const uploadUrl = existing.status === "PENDING" ? await presign(existing.inputKey, contentType) : undefined;
    return respond(200, { ...(await publicJob(existing)), uploadUrl, cacheHit: false });
  }

  const jobId = randomUUID();
  const now = new Date().toISOString();
  const inputKey = `uploads/${jobId}/${fileName}`;
  const item = {
    jobId,
    contentHash,
    status: "PENDING",
    fileName,
    contentType,
    size,
    inputKey,
    createdAt: now,
    updatedAt: now,
  };
  await ddb.send(new PutCommand({ TableName: jobsTable, Item: item }));
  return respond(201, { ...(await publicJob(item)), uploadUrl: await presign(inputKey, contentType), cacheHit: false });
}

async function enqueueJob(jobId) {
  const job = await loadJob(jobId);
  if (job.status === "QUEUED" || job.status === "RUNNING" || job.status === "READY") {
    return respond(200, await publicJob(job));
  }
  if (job.status !== "PENDING") fail(409, "This job cannot be queued.");
  try {
    await s3.send(new HeadObjectCommand({ Bucket: inputBucket, Key: job.inputKey }));
  } catch {
    fail(409, "Upload the video before queueing the job.");
  }
  await sqs.send(new SendMessageCommand({
    QueueUrl: queueUrl,
    MessageBody: JSON.stringify({ jobId }),
  }));
  const updatedAt = new Date().toISOString();
  await ddb.send(new UpdateCommand({
    TableName: jobsTable,
    Key: { jobId },
    UpdateExpression: "SET #status = :queued, updatedAt = :now",
    ConditionExpression: "#status = :pending",
    ExpressionAttributeNames: { "#status": "status" },
    ExpressionAttributeValues: { ":queued": "QUEUED", ":pending": "PENDING", ":now": updatedAt },
  }));
  return respond(202, await publicJob({ ...job, status: "QUEUED", updatedAt }));
}

async function getJob(jobId) {
  return respond(200, await publicJob(await loadJob(jobId)));
}

async function findReusableJob(contentHash) {
  const cached = memoryCache.get(contentHash);
  const now = new Date().toISOString();
  if (cached?.status === "READY" && cached.expiresAt > now) return cached;
  const result = await ddb.send(new QueryCommand({
    TableName: jobsTable,
    IndexName: hashIndex,
    KeyConditionExpression: "contentHash = :hash",
    ExpressionAttributeValues: { ":hash": contentHash },
    ScanIndexForward: false,
    Limit: 5,
  }));
  const reusable = (result.Items || []).find((item) => {
    if (item.status === "READY") return item.expiresAt > now;
    return ["PENDING", "QUEUED", "RUNNING"].includes(item.status);
  });
  if (reusable?.status === "READY") memoryCache.set(contentHash, reusable);
  return reusable;
}

async function loadJob(jobId) {
  if (!jobId) fail(400, "A job id is required.");
  const result = await ddb.send(new GetCommand({ TableName: jobsTable, Key: { jobId } }));
  if (!result.Item) fail(404, "Job not found.");
  return result.Item;
}

async function presign(inputKey, contentType) {
  return getSignedUrl(s3, new PutObjectCommand({
    Bucket: inputBucket,
    Key: inputKey,
    ContentType: contentType,
  }), { expiresIn: 900 });
}

async function publicJob(job) {
  const ready = job.status === "READY" && job.expiresAt > new Date().toISOString();
  let downloadUrl = null;
  if (ready && job.outputKey) {
    downloadUrl = cloudFrontDomain
      ? `https://${cloudFrontDomain}/${job.outputKey}`
      : await getSignedUrl(s3, new GetObjectCommand({ Bucket: outputBucket, Key: job.outputKey }), { expiresIn: 900 });
  }
  return {
    jobId: job.jobId,
    status: ready ? job.status : (job.status === "READY" ? "EXPIRED" : job.status),
    error: job.error || null,
    downloadUrl,
    expiresAt: job.expiresAt || null,
  };
}

function sanitizeName(value) {
  const name = String(value || "video").split(/[/\\]/).pop();
  const clean = name.replace(/[^A-Za-z0-9._-]/g, "_").slice(0, 80);
  return clean || "video";
}

function readJson(event) {
  if (!event.body) return {};
  return JSON.parse(event.isBase64Encoded ? Buffer.from(event.body, "base64").toString("utf8") : event.body);
}

function respond(statusCode, body) {
  return {
    statusCode,
    headers: {
      "content-type": "application/json",
      "access-control-allow-origin": "*",
      "access-control-allow-headers": "content-type",
      "access-control-allow-methods": "GET,POST,OPTIONS",
    },
    body: typeof body === "string" ? body : JSON.stringify(body),
  };
}

function fail(statusCode, message) {
  const error = new Error(message);
  error.statusCode = statusCode;
  throw error;
}
