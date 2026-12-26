import { isRedacted } from "../lib/governance";

type Props = {
  label: string;
  value: string | number | boolean | string[] | null | undefined;
  fullWidth?: boolean;
};

const FieldValue = ({ label, value, fullWidth = false }: Props) => {
  const renderValue = () => {
    if (value === null || value === undefined || value === "") {
      return <span className="text-gray-400">—</span>;
    }

    if (typeof value === "string" && isRedacted(value)) {
      const marking = value.replace("REDACTED: ", "");
      return (
        <span className="inline-flex items-center gap-1 rounded bg-amber-100 px-2 py-0.5 text-xs font-mono font-medium text-amber-900 border border-amber-300">
          LOCKED · {marking}
        </span>
      );
    }

    if (typeof value === "boolean") {
      return (
        <span
          className={`inline-block rounded px-2 py-0.5 text-xs font-medium ${
            value ? "bg-red-100 text-red-800" : "bg-gray-200 text-gray-700"
          }`}
        >
          {value ? "Yes" : "No"}
        </span>
      );
    }

    if (Array.isArray(value)) {
      if (value.length === 0) return <span className="text-gray-400">None</span>;
      return (
        <div className="flex flex-wrap gap-1 mt-0.5">
          {value.map((item) => (
            <span key={item} className="rounded bg-gray-200 px-2 py-0.5 text-xs text-gray-800">
              {item}
            </span>
          ))}
        </div>
      );
    }

    return <span className="text-gray-900 break-words">{value}</span>;
  };

  return (
    <div className={fullWidth ? "col-span-2" : ""}>
      <dt className="text-xs font-medium uppercase tracking-wide text-gray-500">{label}</dt>
      <dd className="mt-0.5 text-sm">{renderValue()}</dd>
    </div>
  );
};

export default FieldValue;
