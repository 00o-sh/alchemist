---
title: "Picture check"
summary: "How Alchemist compares an encode with its source, and what happens when it scores too low."
area: "quality"
order: 10
---

The picture check is optional. After an encode finishes, Alchemist takes up to five 10-second clips spread through the film, or one from each 10 minutes of a film longer than 50, lines each one up with the source frame by frame, and scores it with VMAF from 0 to 100.

Higher scores mean the clip looks more like the source. An average of 90 is conservative for most space-saving profiles. The minimum for any single clip catches a film that is fine except for one bad stretch.

If **Keep the source on low quality** is on, Alchemist throws the encode away when either score is too low.

With the picture check on, **Delete source** only ever deletes a source whose encode passed. If the clips cannot be scored, for example because the encode was tone-mapped to SDR or FFmpeg has no libvmaf, the encode is kept and so is the source. The job log says why.
