const form = document.querySelector("#upload-form");
const fileInput = document.querySelector("#file");
const fileChip = document.querySelector("#file-chip");
const fileName = document.querySelector("#file-name");
const fileSize = document.querySelector("#file-size");
const statusElement = document.querySelector("#status");
const jobIdElement = document.querySelector("#job-id");
const cacheElement = document.querySelector("#cache");
const downloadElement = document.querySelector("#download");
const submitButton = document.querySelector("#submit");
const steps = [...document.querySelectorAll("#steps li")];

const MAX_BYTES = 100 * 1024 * 1024;
const ALLOWED_TYPES = new Set(["video/mp4", "video/quicktime", "video/webm"]);
const STEP_ORDER = ["hash", "upload", "queue", "running", "ready"];

fileInput.addEventListener("change", () => {
  const file = fileInput.files?.[0];
  fileChip.hidden = !file;
  if (!file) return;
  fileName.textContent = file.name;
  fileSize.textContent = formatSize(file.size);
});

function setStatus(text, isError = false) {
  statusElement.textContent = text;
  statusElement.classList.toggle("error", isError);
}

function showJob(jobId) {
  jobIdElement.hidden = !jobId;
  jobIdElement.textContent = jobId ? `Job ${jobId}` : "";
}

function setStage(stage) {
  const activeIndex = STEP_ORDER.indexOf(stage);
  steps.forEach((step, index) => {
    step.classList.toggle("active", index === activeIndex);
    step.classList.toggle("done", activeIndex > index);
  });
}

function clearStage() {
  steps.forEach((step) => step.classList.remove("active", "done"));
}

function apiUrl(path) {
  const base = window.TRANSCODER_CONFIG.apiBase.replace(/\/$/, "");
  return `${base}${path}`;
}

function formatSize(bytes) {
  if (bytes < 1024 * 1024) return `${Math.ceil(bytes / 1024)} KB`;
  return `${(bytes / (1024 * 1024)).toFixed(1)} MB`;
}

async function hashFile(file) {
  const bytes = new Uint8Array(await file.arrayBuffer());
  const subtle = globalThis.crypto?.subtle;
  if (subtle) {
    const digest = await subtle.digest("SHA-256", bytes);
    return [...new Uint8Array(digest)].map((byte) => byte.toString(16).padStart(2, "0")).join("");
  }
  // S3 static website is HTTP, so the browser does not expose crypto.subtle.
  return sha256(bytes);
}

async function readError(response) {
  const body = await response.json().catch(() => ({}));
  return body.error || `Request failed (${response.status})`;
}

function showDownload(url) {
  downloadElement.href = url;
  downloadElement.hidden = false;
}

async function pollJob(jobId) {
  const stageFor = { QUEUED: "queue", RUNNING: "running", READY: "ready" };
  for (let attempt = 0; attempt < 120; attempt += 1) {
    const response = await fetch(apiUrl(`/jobs/${jobId}`));
    if (!response.ok) throw new Error(await readError(response));
    const job = await response.json();
    setStage(stageFor[job.status] || "queue");
    setStatus(job.status === "RUNNING" ? "A worker is transcoding this video." : `Job ${job.status.toLowerCase()}.`);
    if (job.status === "READY" && job.downloadUrl) {
      showDownload(job.downloadUrl);
      setStatus("Ready to download.");
      return;
    }
    if (job.status === "FAILED") throw new Error(job.error || "Transcode failed.");
    if (job.status === "EXPIRED") throw new Error("This result has expired. Submit the video again.");
    await new Promise((resolve) => setTimeout(resolve, 5000));
  }
  throw new Error("The job is still running. Leave the page open or check the job again shortly.");
}

form.addEventListener("submit", async (event) => {
  event.preventDefault();
  const file = fileInput.files?.[0];
  cacheElement.hidden = true;
  downloadElement.hidden = true;
  showJob("");
  clearStage();
  if (!file) {
    setStatus("Choose a video first.", true);
    return;
  }
  if (file.size > MAX_BYTES) {
    setStatus("Videos must be 100 MB or smaller.", true);
    return;
  }
  if (file.type && !ALLOWED_TYPES.has(file.type)) {
    setStatus("Use an MP4, MOV, or WebM file.", true);
    return;
  }

  submitButton.disabled = true;
  try {
    setStage("hash");
    setStatus("Checking whether this exact file was already transcoded.");
    const contentHash = await hashFile(file);
    const created = await fetch(apiUrl("/jobs"), {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        fileName: file.name,
        contentType: file.type || "video/mp4",
        contentHash,
        size: file.size,
      }),
    });
    if (!created.ok) throw new Error(await readError(created));
    const job = await created.json();
    showJob(job.jobId);

    if (job.cacheHit) {
      setStage("ready");
      cacheElement.hidden = false;
      setStatus("Ready from cache.");
      showDownload(job.downloadUrl);
      return;
    }

    if (!job.uploadUrl) {
      setStage("queue");
      setStatus("This file is already being transcoded.");
      await pollJob(job.jobId);
      return;
    }

    setStage("upload");
    setStatus("Uploading. The request will return as soon as the file is stored.");
    const uploaded = await fetch(job.uploadUrl, {
      method: "PUT",
      headers: { "content-type": file.type || "video/mp4" },
      body: file,
    });
    if (!uploaded.ok) throw new Error("Upload to storage failed.");

    setStage("queue");
    setStatus("Queued. A worker will pick this up when it scales out.");
    const queued = await fetch(apiUrl(`/jobs/${job.jobId}/enqueue`), { method: "POST" });
    if (!queued.ok) throw new Error(await readError(queued));
    await pollJob(job.jobId);
  } catch (error) {
    setStatus(error.message, true);
  } finally {
    submitButton.disabled = false;
  }
});
