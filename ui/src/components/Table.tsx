type TableProps<T> = {
  rows: T[];
};

export const Table = <T extends object>({ rows }: TableProps<T>) => {
  if (rows.length === 0) {
    return <p>No data available.</p>;
  }

  const columns = Object.keys(rows[0]);

  return (
    <div className="w-full overflow-x-auto bg-gray-100 rounded-md">
      <table className="w-full">
        <thead>
          <tr className="text-left">
            {columns.map((column) => (
              <th key={column} className="px-4 py-2 bg-gray-300">
                {column}
              </th>
            ))}
          </tr>
        </thead>

        <tbody>
          {rows.map((row, index) => (
            <tr key={index}>
              {columns.map((column) => (
                <td key={column} className="px-4 py-2 border-solid border-gray-300 border-1">
                  {String(row[column as keyof T] ?? "")}
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
};

export default Table;
