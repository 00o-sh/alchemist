import { useEffect, useState } from "react";
import { apiJson, isApiError } from "../lib/api";

interface Playback {
    connected: boolean;
    days: number;
    plays: number;
    devices: { player: string; platform: string; direct: number; transcoded: number }[];
    transcodes: { title: string; player: string; started: number; quality_profile: string }[];
}

/** How converted files play, from Tautulli. Shows nothing without Tautulli. */
export default function PlaybackInsight() {
    const [data, setData] = useState<Playback | null>(null);
    const [error, setError] = useState<string | null>(null);

    useEffect(() => {
        apiJson<Playback>("/api/tautulli/playback")
            .then(setData)
            .catch((e: unknown) => setError(isApiError(e) ? e.message : "Failed to load the watch history."));
    }, []);

    if (!error && !data?.connected) {
        return null;
    }

    return (
        <section className="space-y-3" aria-labelledby="playback-title">
            <h2 id="playback-title" className="text-sm font-semibold text-helios-ink">How AV1 files play</h2>
            {error && <p role="alert" className="text-sm text-status-error">{error}</p>}
            {data?.connected && (
                data.devices.length === 0 ? (
                    <p className="text-sm text-helios-slate">
                        No AV1 file among the {data.plays} plays of the last {data.days} days.
                    </p>
                ) : (
                    <>
                        <p className="text-sm text-helios-slate">
                            Plays of AV1 files in the last {data.days} days. Direct means that Plex sent the picture as it is.
                        </p>
                        <div className="overflow-x-auto rounded-md border border-helios-line">
                            <table className="w-full text-left text-sm">
                                <thead className="border-b border-helios-line text-[13px] text-helios-slate">
                                    <tr>
                                        <th scope="col" className="px-4 py-2 font-medium">Device</th>
                                        <th scope="col" className="px-4 py-2 text-right font-medium">Direct</th>
                                        <th scope="col" className="px-4 py-2 text-right font-medium">Converted by Plex</th>
                                    </tr>
                                </thead>
                                <tbody className="divide-y divide-helios-line/80">
                                    {data.devices.map((device) => (
                                        <tr key={`${device.player}-${device.platform}`}>
                                            <td className="px-4 py-2 text-helios-ink">
                                                {device.player}
                                                <span className="ml-2 text-[13px] text-helios-slate">{device.platform}</span>
                                            </td>
                                            <td className="px-4 py-2 text-right font-mono">{device.direct}</td>
                                            <td className="px-4 py-2 text-right font-mono">{device.transcoded}</td>
                                        </tr>
                                    ))}
                                </tbody>
                            </table>
                        </div>
                        {data.transcodes.length > 0 && (
                            <ul className="space-y-1 text-[13px] text-helios-slate">
                                {data.transcodes.slice(0, 5).map((play) => (
                                    <li key={`${play.started}-${play.player}`}>
                                        {play.title} on {play.player}
                                        {play.quality_profile && play.quality_profile !== "Original"
                                            ? `: the player asked for ${play.quality_profile}`
                                            : ": converted at original quality"}
                                    </li>
                                ))}
                            </ul>
                        )}
                    </>
                )
            )}
        </section>
    );
}
