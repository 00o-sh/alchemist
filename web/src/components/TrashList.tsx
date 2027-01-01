import { useCallback, useEffect, useState } from "react";
import { apiAction, apiJson, isApiError } from "../lib/api";
import { formatBytes } from "../lib/format";
import { showToast } from "../lib/toast";
import Button from "./ui/Button";
import ConfirmDialog from "./ui/ConfirmDialog";

interface TrashItem {
    id: number;
    original_path: string;
    kind: string;
    size_bytes: number;
    delete_after: number;
}

export default function TrashList() {
    const [items, setItems] = useState<TrashItem[] | null>(null);
    const [error, setError] = useState<string | null>(null);
    const [busy, setBusy] = useState(false);
    const [deleting, setDeleting] = useState<TrashItem | null>(null);

    const load = useCallback(async () => {
        try {
            setItems(await apiJson<TrashItem[]>("/api/trash"));
            setError(null);
        } catch (e) {
            setError(isApiError(e) ? e.message : "Failed to load the trash");
        }
    }, []);

    useEffect(() => {
        void load();
    }, [load]);

    const act = async (path: string, method: string, done: string) => {
        setBusy(true);
        try {
            await apiAction(path, { method });
            showToast({ kind: "success", title: "Trash", message: done });
        } catch (e) {
            showToast({ kind: "error", title: "Trash", message: isApiError(e) ? e.message : "That did not work" });
        } finally {
            setBusy(false);
            await load();
        }
    };

    const total = (items ?? []).reduce((sum, item) => sum + item.size_bytes, 0);

    return (
        <section className="space-y-3" aria-labelledby="trash-title">
            <h3 id="trash-title" className="text-sm font-semibold text-helios-ink">
                Trash{items && items.length > 0 ? ` (${items.length}, ${formatBytes(total)})` : ""}
            </h3>
            {error && <p className="text-sm text-status-error">{error}</p>}
            {items && items.length === 0 && <p className="text-[13px] text-helios-slate">The trash is empty.</p>}
            {items && items.length > 0 && (
                <>
                    <p className="text-[13px] text-helios-slate">
                        Restoring an original moves its conversion here and keeps Alchemist from converting it again.
                    </p>
                    <ul className="divide-y divide-helios-line/80 rounded-md border border-helios-line">
                        {items.map((item) => (
                            <li key={item.id} className="flex flex-wrap items-center gap-3 px-4 py-3">
                                <div className="min-w-0 flex-1">
                                    <p className="break-all font-mono text-[13px] text-helios-ink">{item.original_path}</p>
                                    <p className="mt-0.5 text-[13px] text-helios-slate">
                                        {item.kind === "converted" ? "Conversion" : "Original"}, {formatBytes(item.size_bytes)}, deleted
                                        after {new Date(item.delete_after * 1000).toLocaleString()}
                                    </p>
                                </div>
                                <Button
                                    variant="secondary"
                                    disabled={busy}
                                    onClick={() => void act(`/api/trash/${item.id}/restore`, "POST", "The file is back in its place.")}
                                >
                                    Restore
                                </Button>
                                <Button variant="ghost-danger" disabled={busy} onClick={() => setDeleting(item)}>
                                    Delete now
                                </Button>
                            </li>
                        ))}
                    </ul>
                </>
            )}
            <ConfirmDialog
                open={deleting !== null}
                title="Delete this file for good?"
                description={deleting?.original_path ?? ""}
                confirmLabel="Delete"
                tone="danger"
                onClose={() => setDeleting(null)}
                onConfirm={async () => {
                    if (deleting) {
                        await act(`/api/trash/${deleting.id}`, "DELETE", "The file is deleted.");
                    }
                }}
            />
        </section>
    );
}
