import {
  Bar,
  BarChart,
  Cell,
  LabelList,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";

const STATUS_COLOR = {
  completed: "var(--st-good)",
  processing: "var(--st-info)",
  pending: "var(--st-muted)",
  failed: "var(--st-critical)",
  dead_letter: "var(--st-serious)",
};
const LABELS = {
  completed: "Completed",
  processing: "Processing",
  pending: "Pending",
  failed: "Failed",
  dead_letter: "Dead letter",
};

function TipContent({ active, payload }) {
  if (!active || !payload || !payload.length) return null;
  const p = payload[0].payload;
  return (
    <div className="rc-tip">
      <div className="k">{p.name}</div>
      <div><strong>{p.count}</strong> dataset(s)</div>
    </div>
  );
}

// Magnitude by identity (status) → horizontal bars, one color per status,
// with direct value labels (so status colour never carries meaning alone).
export default function StatusChart({ datasets }) {
  const order = ["completed", "processing", "pending", "failed", "dead_letter"];
  const data = order.map((k) => ({
    key: k,
    name: LABELS[k],
    count: datasets?.[k] ?? 0,
  }));

  return (
    <ResponsiveContainer width="100%" height={220}>
      <BarChart
        layout="vertical"
        data={data}
        margin={{ top: 4, right: 28, left: 8, bottom: 0 }}
        barCategoryGap={8}
      >
        <XAxis type="number" hide allowDecimals={false} />
        <YAxis
          type="category"
          dataKey="name"
          width={92}
          tick={{ fill: "var(--text-secondary)", fontSize: 12 }}
          axisLine={false}
          tickLine={false}
        />
        <Tooltip content={<TipContent />} cursor={{ fill: "var(--grid)", opacity: 0.4 }} />
        <Bar dataKey="count" radius={[0, 4, 4, 0]} isAnimationActive={false} barSize={20}>
          {data.map((d) => (
            <Cell key={d.key} fill={STATUS_COLOR[d.key]} />
          ))}
          <LabelList
            dataKey="count"
            position="right"
            style={{ fill: "var(--text-secondary)", fontSize: 12, fontWeight: 600 }}
          />
        </Bar>
      </BarChart>
    </ResponsiveContainer>
  );
}
