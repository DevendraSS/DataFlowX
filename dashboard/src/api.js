// API base is derived from the host the dashboard is served from, so it works
// on localhost now and on an EC2 IP later without rebuilding.
const HOST = window.location.hostname || "localhost";
export const API_BASE = `http://${HOST}:8000`;
export const WS_BASE = `ws://${HOST}:8000`;

export async function getJSON(path) {
  const res = await fetch(`${API_BASE}${path}`);
  if (!res.ok) throw new Error(`${res.status} ${res.statusText}`);
  return res.json();
}

export async function uploadFile(file, kind) {
  const form = new FormData();
  form.append("file", file);
  const res = await fetch(`${API_BASE}/upload/${kind}`, {
    method: "POST",
    body: form,
  });
  const body = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(body.detail || `Upload failed (${res.status})`);
  return body;
}
