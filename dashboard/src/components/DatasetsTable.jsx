function Badge({ status }) {
  const label = status.replace("_", " ");
  return (
    <span className={`badge ${status}`}>
      <span className="bdot" />
      {label}
    </span>
  );
}

export default function DatasetsTable({ datasets }) {
  if (!datasets || datasets.length === 0) {
    return <p className="empty">No datasets yet — upload one to get started.</p>;
  }
  return (
    <table>
      <thead>
        <tr>
          <th>File</th>
          <th>Type</th>
          <th>Status</th>
          <th>Rows</th>
          <th>Valid</th>
          <th>Invalid</th>
        </tr>
      </thead>
      <tbody>
        {datasets.map((d) => (
          <tr key={d.id}>
            <td>{d.filename}</td>
            <td className="mono">{d.file_type}</td>
            <td><Badge status={d.status} /></td>
            <td>{d.row_count}</td>
            <td>{d.valid_rows}</td>
            <td>{d.invalid_rows}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}
