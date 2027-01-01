//! Finds films that are in the library more than once.

use crate::db::DuplicateCandidate;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;

/// A file on disk, with the job that knows it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Copy {
    pub(crate) id: i64,
    pub(crate) path: String,
    pub(crate) status: String,
}

/// Groups of two or more files that hold the same film, largest group first:
/// files with the same name, and versions side by side in a film's own folder.
/// The job history also knows files that are long gone, so each one is looked
/// up with `exists`, but only where a name occurs more than once.
pub(crate) fn find(
    jobs: Vec<DuplicateCandidate>,
    exists: impl Fn(&Path) -> bool,
) -> Vec<(String, Vec<Copy>)> {
    let mut uses: HashMap<Key, usize> = HashMap::new();
    for key in jobs.iter().flat_map(keys) {
        *uses.entry(key).or_default() += 1;
    }

    let mut present = Vec::new();
    for job in jobs {
        let keys: Vec<Key> = keys(&job).filter(|key| uses[key] > 1).collect();
        if keys.is_empty() {
            continue;
        }
        // A conversion may have taken the place of the original.
        let path = if exists(Path::new(&job.input_path)) {
            job.input_path
        } else if job.status == "completed" && exists(Path::new(&job.output_path)) {
            job.output_path.clone()
        } else {
            continue;
        };
        let copy = Copy {
            id: job.id,
            path,
            status: job.status,
        };
        present.push((copy, job.output_path, keys));
    }

    // A scan also lists what a conversion wrote. That is not another copy.
    let writers: HashMap<String, i64> = present
        .iter()
        .map(|(copy, output, _)| (output.clone(), copy.id))
        .collect();
    present.retain(|(copy, _, _)| {
        writers
            .get(&copy.path)
            .is_none_or(|writer| *writer == copy.id)
    });

    let mut by_key: BTreeMap<Key, BTreeSet<usize>> = BTreeMap::new();
    for (index, (_, _, keys)) in present.iter().enumerate() {
        for key in keys {
            by_key.entry(key.clone()).or_default().insert(index);
        }
    }
    // One film can match by name and by folder: join what overlaps.
    let mut groups: Vec<BTreeSet<usize>> = Vec::new();
    for mut members in by_key.into_values() {
        groups.retain(|group| {
            let apart = group.is_disjoint(&members);
            if !apart {
                members.extend(group);
            }
            apart
        });
        groups.push(members);
    }

    let mut found: Vec<(String, Vec<Copy>)> = groups
        .into_iter()
        .filter(|group| group.len() > 1)
        .filter_map(|group| {
            let mut copies: Vec<Copy> = group
                .into_iter()
                .map(|index| present[index].0.clone())
                .collect();
            copies.sort_by(|a, b| a.path.cmp(&b.path));
            let name = lower_stem(&copies.first()?.path)?;
            Some((name, copies))
        })
        .collect();
    found.sort_by(|a, b| b.1.len().cmp(&a.1.len()).then(a.0.cmp(&b.0)));
    found
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Key {
    Name(String),
    Folder(String),
}

fn keys(job: &DuplicateCandidate) -> impl Iterator<Item = Key> + use<> {
    let name = lower_stem(&job.input_path).map(Key::Name);
    name.into_iter()
        .chain(film_folder(&job.input_path).map(Key::Folder))
}

fn lower_stem(path: &str) -> Option<String> {
    let stem = Path::new(path)
        .file_stem()?
        .to_string_lossy()
        .to_lowercase();
    (!stem.is_empty()).then_some(stem)
}

/// The folder of a file that is a version of the film the folder is named
/// after, as in `Film (2001)/Film (2001) 1080p.mkv`. Parts, episodes and
/// extras are not.
fn film_folder(path: &str) -> Option<String> {
    let folder = Path::new(path).parent()?;
    let title = folder.file_name()?.to_string_lossy().to_lowercase();
    let (_, year) = title.strip_suffix(')')?.rsplit_once('(')?;
    let stem = lower_stem(path)?;
    let rest = stem.strip_prefix(&title)?;
    (year.len() == 4 && is_number(year) && !is_part_episode_or_extra(rest))
        .then(|| folder.to_string_lossy().into_owned())
}

/// What follows the title in a lowercase file name.
fn is_part_episode_or_extra(rest: &str) -> bool {
    const PARTS: [&str; 6] = ["cd", "dvd", "disc", "disk", "part", "pt"];
    const EXTRAS: [&str; 9] = [
        "-trailer",
        "-sample",
        "-behindthescenes",
        "-deleted",
        "-featurette",
        "-interview",
        "-scene",
        "-short",
        "-other",
    ];
    let words: Vec<&str> = rest
        .split(|letter: char| !letter.is_alphanumeric())
        .filter(|word| !word.is_empty())
        .collect();
    let episode = |word: &str| {
        word.strip_prefix('s')
            .and_then(|word| word.split_once('e'))
            .is_some_and(|(season, episode)| is_number(season) && is_number(episode))
    };
    let part = |index: usize, word: &str| {
        PARTS.iter().any(|part| {
            word.strip_prefix(part).is_some_and(|number| {
                is_number(number)
                    || number.is_empty() && words.get(index + 1).is_some_and(|next| is_number(next))
            })
        })
    };
    EXTRAS.iter().any(|extra| rest.ends_with(extra))
        || words
            .iter()
            .enumerate()
            .any(|(index, word)| episode(word) || part(index, word))
}

fn is_number(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn job(id: i64, input: &str, output: &str, status: &str) -> DuplicateCandidate {
        DuplicateCandidate {
            id,
            input_path: input.to_string(),
            output_path: output.to_string(),
            status: status.to_string(),
        }
    }

    /// The paths of each group, given the files on disk.
    fn groups(jobs: &[DuplicateCandidate], files: &[&str]) -> Vec<Vec<String>> {
        find(jobs.to_vec(), |path| {
            files.iter().any(|file| Path::new(file) == path)
        })
        .into_iter()
        .map(|(_, copies)| copies.into_iter().map(|copy| copy.path).collect())
        .collect()
    }

    #[test]
    fn only_files_that_are_still_there_count() {
        let jobs = [
            job(
                1,
                "/old/Film (2001).mkv",
                "/old/Film (2001)-new.mkv",
                "completed",
            ),
            job(2, "/a/Film (2001).mkv", "/a/Film (2001)-new.mkv", "queued"),
            job(
                3,
                "/b/film (2001).mp4",
                "/b/film (2001)-new.mkv",
                "completed",
            ),
        ];
        assert!(groups(&jobs, &["/a/Film (2001).mkv"]).is_empty());
        // The original of job 3 was replaced by its conversion.
        assert_eq!(
            groups(&jobs, &["/a/Film (2001).mkv", "/b/film (2001)-new.mkv"]),
            [["/a/Film (2001).mkv", "/b/film (2001)-new.mkv"]]
        );
    }

    #[test]
    fn two_versions_in_the_folder_of_a_film_are_duplicates() {
        let bluray = "/a/On the Line (2022)/On the Line (2022) (Bluray-1080p).mp4";
        let web = "/a/On the Line (2022)/On the Line (2022) (WEBRip-1080p).mp4";
        let jobs = [
            job(1, bluray, "/o/1.mkv", "skipped"),
            job(2, web, "/o/2.mkv", "skipped"),
        ];
        assert_eq!(groups(&jobs, &[bluray, web]), [[bluray, web]]);
        assert!(groups(&jobs, &[web]).is_empty());
    }

    #[test]
    fn the_same_copy_is_listed_once() {
        // One copy has the same name elsewhere, the other the same folder.
        let paths = [
            "/a/Film (2001)/Film (2001) 1080p.mkv",
            "/a/Film (2001)/Film (2001) 2160p.mkv",
            "/b/Film (2001) 1080p.mkv",
        ];
        let jobs: Vec<_> = (1..)
            .zip(paths)
            .map(|(id, path)| job(id, path, "/none", "queued"))
            .collect();
        assert_eq!(groups(&jobs, &paths), [paths]);
    }

    #[test]
    fn a_conversion_beside_its_original_is_not_a_duplicate() {
        let original = "/a/Film (2001)/Film (2001).mkv";
        let converted = "/a/Film (2001)/Film (2001)-alchemist.mkv";
        let jobs = [
            job(1, original, converted, "completed"),
            job(2, converted, "/none", "skipped"),
        ];
        assert!(groups(&jobs, &[original, converted]).is_empty());
        // Nor is the conversion counted twice once the original is gone.
        assert!(groups(&jobs, &[converted]).is_empty());
    }

    #[test]
    fn parts_episodes_and_extras_are_not_versions_of_a_film() {
        for (folder, names) in [
            ("Film (2001)", ["Film (2001) - cd1", "Film (2001) - cd2"]),
            ("Film (2001)", ["Film (2001) part 1", "Film (2001) part 2"]),
            ("Film (2001)", ["Film (2001)", "Film (2001)-trailer"]),
            (
                "Show (2020)",
                ["Show (2020) - S01E01", "Show (2020) - s01e02"],
            ),
            ("Season 1", ["Show S01E01", "Show S01E02"]),
            ("Downloads", ["Downloads one", "Downloads two"]),
        ] {
            let paths = names.map(|name| format!("/a/{folder}/{name}.mkv"));
            let jobs = [
                job(1, &paths[0], "/none", "queued"),
                job(2, &paths[1], "/none", "queued"),
            ];
            let files: Vec<&str> = paths.iter().map(String::as_str).collect();
            assert!(groups(&jobs, &files).is_empty(), "{paths:?}");
        }
    }
}
