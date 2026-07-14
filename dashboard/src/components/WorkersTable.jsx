export default function WorkersTable({ workers }) {
  if (!workers || workers.length === 0) {
    return <p className="empty">No active workers detected.</p>;
  }
  return (
    <table>
      <thead>
        <tr>
          <th>Worker ID</th>
          <th>CPU %</th>
          <th>Records</th>
        </tr>
      </thead>
      <tbody>
        {workers.map((w) => (
          <tr key={w.id}>
            <td className="mono">{w.id}</td>
            <td>{w.cpu.toFixed(1)}%</td>
            <td>{w.records.toLocaleString()}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}
