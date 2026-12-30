import { useEffect, useState } from "react";
import { apiAction, apiJson, isApiError } from "../lib/api";
import { showToast } from "../lib/toast";
import { ToggleRow } from "./ui/FormControls";
import Button from "./ui/Button";
import SkeletonList from "./ui/Skeleton";

interface SettingsBundleResponse {
    settings: {
        quality: {
            enable_vmaf: boolean;
            min_vmaf_score: number;
            min_clip_vmaf_score: number;
            revert_on_low_quality: boolean;
            max_quality_retries?: number;
        };
        [key: string]: unknown;
    };
    source_of_truth: string;
    projection_status: string;
}

export default function QualitySettings() {
    const [bundle, setBundle] = useState<SettingsBundleResponse | null>(null);
    const [loading, setLoading] = useState(true);
    const [saving, setSaving] = useState(false);
    const [error, setError] = useState("");

    const fetchBundle = async () => {
        try {
            const data = await apiJson<SettingsBundleResponse>("/api/settings/bundle");
            setBundle(data);
            setError("");
        } catch (err) {
            setError(isApiError(err) ? err.message : "Unable to load quality settings.");
        } finally {
            setLoading(false);
        }
    };

    useEffect(() => {
        void fetchBundle();
    }, []);

    const handleSave = async () => {
        if (!bundle) return;
        setSaving(true);
        try {
            await apiAction("/api/settings/bundle", {
                method: "PUT",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify(bundle.settings),
            });
            showToast({ kind: "success", title: "Quality", message: "Quality settings saved." });
        } catch (err) {
            const message = isApiError(err) ? err.message : "Failed to save quality settings.";
            setError(message);
            showToast({ kind: "error", title: "Quality", message });
        } finally {
            setSaving(false);
        }
    };

    if (loading) {
        return <SkeletonList count={4} itemClassName="h-10 w-full" />;
    }

    if (!bundle) {
        return <div className="text-sm text-status-error">Failed to load quality settings.</div>;
    }

    const quality = bundle.settings.quality;
    const setQuality = (updates: Partial<SettingsBundleResponse["settings"]["quality"]>) =>
        setBundle({
            ...bundle,
            settings: {
                ...bundle.settings,
                quality: { ...quality, ...updates },
            },
        });

    return (
        <div className="space-y-8" aria-live="polite">
            {error && (
                <div className="rounded-md border border-status-error/30 bg-status-error/10 px-4 py-3 text-sm text-status-error">
                    {error}
                </div>
            )}

            <section className="space-y-4">
                <h3 className="text-sm font-semibold text-helios-ink">Quality check</h3>
                <div className="divide-y divide-helios-line/80">
                    <ToggleRow
                        title="Check the picture"
                        body={<>Compare a few clips of each encode with the source (VMAF). <a href="/help/quality" className="text-helios-solar hover:underline">How quality checks work</a></>}
                        checked={quality.enable_vmaf}
                        onChange={(checked) => setQuality({ enable_vmaf: checked })}
                    />
                    <ToggleRow
                        title="Keep the source on low quality"
                        body="Throw away the encode if its score is below the minimum."
                        checked={quality.revert_on_low_quality}
                        onChange={(checked) => setQuality({ revert_on_low_quality: checked })}
                    />
                </div>
                {([
                    ["quality-min-vmaf", "Minimum average score", "min_vmaf_score"],
                    ["quality-min-clip-vmaf", "Minimum score of any clip", "min_clip_vmaf_score"],
                ] as const).map(([id, label, key]) => (
                    <div key={id} className="space-y-1.5">
                        <label htmlFor={id} className="block text-sm text-helios-slate">{label}</label>
                        <input
                            id={id}
                            type="number"
                            min="0"
                            max="100"
                            step="0.5"
                            value={quality[key] ?? ""}
                            onChange={(e) => setQuality({ [key]: parseFloat(e.target.value) || 0 })}
                            className="w-full max-w-[10rem] rounded-md border border-helios-line bg-helios-main px-3 py-2 text-sm text-helios-ink outline-none focus:border-helios-solar"
                        />
                    </div>
                ))}
                <div className="space-y-1.5">
                    <label htmlFor="quality-retries" className="block text-sm text-helios-slate">Tries at better quality</label>
                    <input
                        id="quality-retries"
                        type="number"
                        min="0"
                        max="5"
                        step="1"
                        value={quality.max_quality_retries ?? 2}
                        onChange={(e) => setQuality({ max_quality_retries: Math.min(5, Math.max(0, parseInt(e.target.value, 10) || 0)) })}
                        className="w-full max-w-[10rem] rounded-md border border-helios-line bg-helios-main px-3 py-2 text-sm text-helios-ink outline-none focus:border-helios-solar"
                    />
                    <p className="text-[13px] text-helios-slate">A file that scores too low goes to the end of the queue and is encoded again at better quality. Short test clips pick the setting first. 0 turns both off.</p>
                </div>
            </section>

            <div className="flex justify-end border-t border-helios-line/80 pt-4">
                <Button
                    onClick={() => void handleSave()}
                    disabled={saving}
                >
                    {saving ? "Saving..." : "Save settings"}
                </Button>
            </div>
        </div>
    );
}
