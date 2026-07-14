export default function StatTile({ label, value, suffix, accent }) {
  return (
    <div className="tile">
      <p className="label">{label}</p>
      <div className="value">
        {value}
        {suffix ? <small> {suffix}</small> : null}
      </div>
      {accent ? <span className="accent" style={{ background: accent }} /> : null}
    </div>
  );
}
