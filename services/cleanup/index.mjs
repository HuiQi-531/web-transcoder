import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { DeleteCommand, DynamoDBDocumentClient, ScanCommand } from "@aws-sdk/lib-dynamodb";
import { DeleteObjectCommand, S3Client } from "@aws-sdk/client-s3";

const region = process.env.AWS_REGION || "ap-southeast-2";
const jobsTable = process.env.JOBS_TABLE;
const inputBucket = process.env.INPUT_BUCKET;
const outputBucket = process.env.OUTPUT_BUCKET;
const ttlSeconds = Number(process.env.TTL_SECONDS || 7200);

const ddb = DynamoDBDocumentClient.from(new DynamoDBClient({ region }));
const s3 = new S3Client({ region });

export async function handler() {
  const cutoff = new Date(Date.now() - ttlSeconds * 1000).toISOString();
  let startKey;
  let removed = 0;
  do {
    const page = await ddb.send(new ScanCommand({
      TableName: jobsTable,
      ExclusiveStartKey: startKey,
      ProjectionExpression: "jobId, #status, inputKey, outputKey, expiresAt, createdAt",
      ExpressionAttributeNames: { "#status": "status" },
    }));
    for (const item of page.Items || []) {
      if (!isExpired(item, cutoff)) continue;
      await deleteStored(inputBucket, item.inputKey);
      await deleteStored(outputBucket, item.outputKey);
      await ddb.send(new DeleteCommand({ TableName: jobsTable, Key: { jobId: item.jobId } }));
      removed += 1;
    }
    startKey = page.LastEvaluatedKey;
  } while (startKey);
  console.log(`Removed ${removed} expired jobs`);
  return { removed };
}

function isExpired(item, cutoff) {
  if (item.expiresAt) return item.expiresAt < new Date().toISOString();
  if (item.status === "QUEUED" || item.status === "RUNNING") return false;
  return item.createdAt < cutoff;
}

async function deleteStored(bucket, key) {
  if (!bucket || !key) return;
  await s3.send(new DeleteObjectCommand({ Bucket: bucket, Key: key }));
}
