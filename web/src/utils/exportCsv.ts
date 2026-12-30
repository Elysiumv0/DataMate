/** Export tabular columns + rows as UTF-8 BOM CSV so Microsoft Excel displays Vietnamese accents cleanly. */
export function downloadTableAsCsv(filename: string, columns: string[], rows: unknown[][]): void {
  const escapeCell = (v: unknown): string => {
    const s = v === null || v === undefined ? "" : String(v);
    if (/[",\r\n]/.test(s)) {
      return `"${s.replace(/"/g, '""')}"`;
    }
    return s;
  };
  const lines = [columns.map(escapeCell).join(","), ...rows.map((r) => r.map(escapeCell).join(","))];
  const blob = new Blob(["\ufeff" + lines.join("\r\n")], { type: "text/csv;charset=utf-8;" });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = filename.endsWith(".csv") ? filename : `${filename}.csv`;
  document.body.appendChild(a);
  a.click();
  a.remove();
  URL.revokeObjectURL(url);
}
