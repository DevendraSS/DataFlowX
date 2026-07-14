import { useRef, useState } from "react";
import { uploadFile } from "../api.js";

export default function UploadPanel({ onUploaded }) {
  const inputRef = useRef(null);
  const [msg, setMsg] = useState("");
  const [busy, setBusy] = useState(false);

  async function handleFile(file) {
    if (!file) return;
    const lower = file.name.toLowerCase();
    const kind = lower.endsWith(".csv") ? "csv" : lower.endsWith(".json") ? "json" : null;
    if (!kind) {
      setMsg("⚠️ Please choose a .csv or .json file.");
      return;
    }
    setBusy(true);
    setMsg(`Uploading ${file.name}…`);
    try {
      const res = await uploadFile(file, kind);
      setMsg(`✅ Queued ${file.name} — job ${res.job_id.slice(0, 8)}…`);
      onUploaded?.();
    } catch (e) {
      setMsg(`❌ ${e.message}`);
    } finally {
      setBusy(false);
      if (inputRef.current) inputRef.current.value = "";
    }
  }

  return (
    <div className="uploader">
      <input
        ref={inputRef}
        type="file"
        accept=".csv,.json"
        style={{ display: "none" }}
        onChange={(e) => handleFile(e.target.files?.[0])}
      />
      <button
        className="btn"
        disabled={busy}
        onClick={() => inputRef.current?.click()}
      >
        {busy ? "Uploading…" : "Upload CSV / JSON"}
      </button>
      {msg ? <span className="msg">{msg}</span> : null}
    </div>
  );
}
