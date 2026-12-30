#!/bin/sh
# Compares finished conversions with the originals still next to them.
# Reads only: it never changes, moves or deletes a file.
#
# For every "NAME-alchemist.mkv" with its original beside it: length, picture
# codec and size, how the end of the picture decodes, all of the sound, the
# sound tracks, and a VMAF score of three clips (0 to 100, 100 is identical).
#
#   docker run -d --name av1check --user 99:100 \
#     -v /path/to/movies:/movies:ro -v /path/to/this/script:/check.sh:ro \
#     --entrypoint sh ghcr.io/00o-sh/alchemist:rolling /check.sh /movies
#   docker logs -f av1check
set -u
DIR=${1:-/movies}
SUFFIX=${SUFFIX:--alchemist}
FFMPEG=${FFMPEG:-ffmpeg}
VMAF=${VMAF:-ffmpeg-vmaf}
PASS=${PASS:-90}       # average of the clips
CLIP_PASS=${CLIP_PASS:-80}
SHIFT=3                # joined parts can move the picture a frame or so
THREADS=$(nproc)

probe() { ffprobe -v error -select_streams "$1" -show_entries "$2" -of csv=p=0 "$3" 2>/dev/null; }
seconds() { probe v:0 format=duration "$1" | head -n 1 | tr -dc '0-9.'; }
# Every sound track as "eng aac 6ch".
tracks() {
    ffprobe -v error -select_streams a -show_entries stream=codec_name,channels:stream_tags=language \
        -of default=nw=1 "$1" 2>/dev/null | awk -F= '
        function out() { if (c != "") { printf "%s%s %s %sch", s, (l == "" ? "?" : l), c, n; s = ", " } }
        $1 == "codec_name" { out(); c = $2; n = ""; l = "" }
        $1 == "channels" { n = $2 }
        $1 == "TAG:language" { l = $2 }
        END { out() }'
}
# One time base for both files, or an MP4 and an MKV pair up the wrong frames.
pick() { echo "trim=start_frame=$1:end_frame=$(($1 + $2)),settb=1/24,setpts=N"; }

# score ENCODED ORIGINAL START FRAMES
score() {
    small="scale=480:270:flags=fast_bilinear,format=gray"
    n=$((2 * SHIFT + 1))
    graph="[0:v:0]$(pick $SHIFT "$4"),$small,split=$n"
    tail=""
    i=0; e=""; s=""; maps=""
    while [ $i -lt $n ]; do
        e="$e[e$i]"; s="$s[s$i]"
        tail="$tail;[s$i]$(pick $i "$4")[t$i];[e$i][t$i]psnr@shift$i[o$i]"
        maps="$maps -map [o$i] -f null -"
        i=$((i + 1))
    done
    secs=$(awk -v f="$4" -v r="$fps" 'BEGIN { print f / r + 1 }')
    # shellcheck disable=SC2086 # maps is a list of arguments
    best=$($VMAF -hide_banner -nostdin -nostats \
        -ss "$3" -t "$secs" -an -sn -dn -i "$1" -ss "$3" -t "$secs" -an -sn -dn -i "$2" \
        -filter_complex "$graph$e;[1:v:0]$small,split=$n$s$tail" $maps 2>&1 |
        sed -n 's/.*psnr@shift\([0-9]*\) .*average:\([0-9.inf]*\).*/\2 \1/p' |
        sed 's/^inf/999/' | sort -rn | head -n 1 | cut -d' ' -f2)
    [ -n "$best" ] || return 1
    $VMAF -hide_banner -nostdin -nostats \
        -ss "$3" -t "$secs" -an -sn -dn -i "$1" -ss "$3" -t "$secs" -an -sn -dn -i "$2" \
        -filter_complex "[0:v:0]$(pick $SHIFT "$4"),format=yuv420p[a];[1:v:0]$(pick "$best" "$4"),format=yuv420p[b];[a][b]libvmaf=n_threads=$THREADS" \
        -f null - 2>&1 | sed -n 's/.*VMAF score: \([0-9.]*\).*/\1/p'
}

list=$(mktemp)
result=$(mktemp)
trap 'rm -f "$list" "$result"' EXIT
find "$DIR" -type f -name "*$SUFFIX.mkv" | sort > "$list"
echo "$(wc -l < "$list") converted files found in $DIR"

while IFS= read -r new; do
    old=""
    for ext in mkv mp4 m4v avi mov ts m2ts webm wmv; do
        if [ -f "${new%"$SUFFIX".mkv}.$ext" ]; then old="${new%"$SUFFIX".mkv}.$ext"; break; fi
    done
    [ -n "$old" ] || { echo "SKIP  $(basename "$new"): no original beside it"; continue; }
    bad=""
    a=$(seconds "$old"); b=$(seconds "$new")
    awk -v a="${a:-0}" -v b="${b:-0}" 'BEGIN { d = a - b; if (d < 0) d = -d; exit !(a > 0 && b > 0 && d <= 3) }' ||
        bad="$bad; length ${b:-?}s, original ${a:-?}s"
    codec=$(probe v:0 stream=codec_name "$new" | head -n 1 | tr -d ,)
    [ "$codec" = av1 ] || bad="$bad; picture is ${codec:-unreadable}, not av1"
    so=$(probe v:0 stream=width,height "$old" | head -n 1 | cut -d, -f1,2 | tr , x); sn=$(probe v:0 stream=width,height "$new" | head -n 1 | cut -d, -f1,2 | tr , x)
    [ "$so" = "$sn" ] || bad="$bad; picture size $sn, original $so"
    ta=$(tracks "$old"); tb=$(tracks "$new")
    [ -z "$ta" ] || [ -n "$tb" ] || bad="$bad; no sound"

    fps=$(probe v:0 stream=r_frame_rate "$old" | head -n 1 | tr -d , | awk -F/ '{ r = $2 ? $1 / $2 : $1; print (r > 0 ? r : 24) }')
    frames=$($FFMPEG -hide_banner -nostdin -v error -progress pipe:1 -sseof -10 -i "$new" -map 0:v:0 -f null - 2>/dev/null |
        sed -n 's/^frame= *//p' | tail -n 1)
    awk -v n="${frames:-0}" -v r="$fps" 'BEGIN { exit !(n >= 8 * r) }' || bad="$bad; the last 10 seconds do not play"

    if [ -n "$tb" ]; then
        sound=$($FFMPEG -hide_banner -nostdin -v error -progress pipe:1 -i "$new" -map 0:a -vn -sn -dn -f null - 2>&1)
        echo "$sound" | grep -qE 'Error while decoding|Error submitting packet|Invalid data found|ended prematurely|exceeds containing' &&
            bad="$bad; damaged sound"
        end=$(echo "$sound" | sed -n 's/^out_time_us=\([0-9]*\)$/\1/p' | tail -n 1)
        # A film may end with a stretch without sound: then the original's ends there too.
        if ! awk -v e="${end:-0}" -v b="${b:-0}" 'BEGIN { exit !(e / 1000000 + 30 >= b) }'; then
            olds=$($FFMPEG -hide_banner -nostdin -v error -progress pipe:1 -i "$old" -map 0:a -vn -sn -dn -f null - 2>/dev/null |
                sed -n 's/^out_time_us=\([0-9]*\)$/\1/p' | tail -n 1)
            awk -v e="${end:-0}" -v o="${olds:-0}" 'BEGIN { exit !(o > 0 && e + 30000000 >= o) }' ||
                bad="$bad; the sound ends at $(awk -v e="${end:-0}" 'BEGIN { print int(e / 1000000) }')s of ${b}s"
        fi
    fi

    clip=$(awk -v r="$fps" 'BEGIN { print int(5 * r) }')
    scores=""
    for part in 0.17 0.5 0.83; do
        at=$(awk -v b="${b:-0}" -v p="$part" 'BEGIN { t = b * p; m = t % 600; if ((m < 8 || m > 590) && t + 40 < b) t += 20; printf "%.3f", t }')
        got=$(score "$new" "$old" "$at" "$clip")
        scores="$scores ${got:-none}"
    done
    verdict=$(echo "$scores" | awk -v p="$PASS" -v c="$CLIP_PASS" '
        { for (i = 1; i <= NF; i++) { if ($i == "none") none = 1; t += $i; if (i == 1 || $i < low) low = $i } }
        END { if (none) print "a clip could not be scored"; else if (t / NF < p || low < c) print "picture score too low" }')
    [ -z "$verdict" ] || bad="$bad; $verdict"

    if [ -z "$bad" ]; then state=OK; else state=BAD; fi
    echo "$state" >> "$result"
    printf '%-4s %s\n     %s -> %s GB | picture %s | sound: %s\n' "$state" "$(basename "$old")" \
        "$(stat -c %s "$old" | awk '{ printf "%.1f", $1 / 1e9 }')" "$(stat -c %s "$new" | awk '{ printf "%.1f", $1 / 1e9 }')" \
        "$(echo "$scores" | awk '{ for (i = 1; i <= NF; i++) printf "%s%s", (i > 1 ? "/" : ""), ($i == "none" ? "none" : int($i + 0.5)) }')" "${tb:-none}"
    [ -z "$bad" ] || echo "     PROBLEM: ${bad#; }"
done < "$list"
echo "FINISHED: $(grep -c OK "$result") good, $(grep -c BAD "$result") with a problem"
