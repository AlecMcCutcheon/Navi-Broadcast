/// The current iBroadcast metadata written into every downloaded file.
/// iBroadcast's original download is byte-for-byte the uploaded file, so its
/// embedded tags can be older than edits made in iBroadcast. The 128 kbps
/// stream has no usable tags either. Writing these fields and the cover from
/// the current library makes the local file match iBroadcast now.
#[derive(Clone, Default)]
struct DownloadTags {
    title: String,
    artist: String,
    album: String,
    album_artist: String,
    genre: String,
    year: u32,
    track: u32,
    isrc: String,
    cover: Option<(Vec<u8>, String)>,
}

fn cover_fingerprint(mime: &str, data: &[u8]) -> String {
    let mut h = Md5::new();
    h.update(mime.as_bytes());
    h.update(b"\0");
    h.update(data);
    hex::encode(h.finalize())
}

/// iBroadcast artwork for a track: its own artwork, else its album artwork.
fn track_artwork_id(lib: &Library, track: &Value) -> i64 {
    let own = val_i64(track, "artwork_id");
    if own > 0 {
        own
    } else {
        lib.album_artwork_id(&val_id(track, "album_id"))
    }
}

struct CoverFetchError {
    message: String,
    retryable: bool,
}

async fn fetch_cover_once(state: &Arc<AppState>, lib: &Library, track: &Value) -> Result<(Vec<u8>, String), CoverFetchError> {
    let artwork_id = track_artwork_id(lib, track);
    if artwork_id <= 0 {
        return Err(CoverFetchError { message: "iBroadcast has no artwork for this track".to_string(), retryable: false });
    }
    let url = state.ib.artwork_url(artwork_id, 1000);
    let resp = state.http.get(&url).send().await.map_err(|err| CoverFetchError {
        message: format!("could not fetch cover: {err}"),
        retryable: true,
    })?;
    let status = resp.status();
    if !status.is_success() {
        let code = status.as_u16();
        let retryable = code == 408 || code == 425 || code == 429 || status.is_server_error();
        return Err(CoverFetchError { message: format!("cover returned HTTP {status}"), retryable });
    }
    let mime = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("image/jpeg")
        .to_string();
    let bytes = resp.bytes().await.map_err(|err| CoverFetchError {
        message: format!("could not read cover: {err}"),
        retryable: true,
    })?;
    if bytes.is_empty() {
        return Err(CoverFetchError { message: "cover was empty".to_string(), retryable: true });
    }
    if bytes.len() > MAX_COVER_BYTES {
        return Err(CoverFetchError { message: "cover is larger than 15 MB".to_string(), retryable: false });
    }
    Ok((bytes.to_vec(), mime))
}

/// Artwork servers occasionally fail one request in a large sync. Retry
/// transient errors so a cover is not left for the next sync.
async fn fetch_cover_with_retries(state: &Arc<AppState>, lib: &Library, track: &Value) -> Result<(Vec<u8>, String), CoverFetchError> {
    const ATTEMPTS: usize = 3;
    let mut last = CoverFetchError { message: "cover fetch failed".to_string(), retryable: true };
    for attempt in 0..ATTEMPTS {
        match fetch_cover_once(state, lib, track).await {
            Ok(cover) => return Ok(cover),
            Err(err) => {
                last = err;
                if !last.retryable || attempt + 1 == ATTEMPTS {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(250 * (attempt as u64 + 1))).await;
            }
        }
    }
    Err(last)
}

/// Fetch the current iBroadcast cover without log lines. Used to compare an
/// older map row that has no saved iBroadcast artwork ID yet.
async fn fetch_remote_cover(state: &Arc<AppState>, lib: &Library, track: &Value) -> Option<(Vec<u8>, String)> {
    fetch_cover_with_retries(state, lib, track).await.ok()
}

async fn fetch_cover_art(state: &Arc<AppState>, lib: &Library, track: &Value) -> Option<(Vec<u8>, String)> {
    if track_artwork_id(lib, track) <= 0 {
        return None;
    }
    let label = format!("{} - {}", lib.track_artist(track), val_str(track, "title"));
    match fetch_cover_with_retries(state, lib, track).await {
        Ok(cover) => Some(cover),
        Err(err) => {
            state.sync.log(format!(
                "Downloaded metadata: cover for {label} could not be fetched ({}); original cover kept",
                err.message
            ));
            None
        }
    }
}

fn picture_mime(content_type: &str) -> MimeType {
    let ct = content_type.to_ascii_lowercase();
    if ct.contains("png") {
        MimeType::Png
    } else if ct.contains("gif") {
        MimeType::Gif
    } else if ct.contains("bmp") {
        MimeType::Bmp
    } else if ct.contains("tiff") {
        MimeType::Tiff
    } else {
        MimeType::Jpeg
    }
}

/// True when the file has an embedded picture. `None` means the file could not
/// be read as audio.
fn file_has_cover(path: &Path) -> Option<bool> {
    let tagged = read_tagged(path)?;
    Some(
        tagged
            .primary_tag()
            .or_else(|| tagged.first_tag())
            .map(|tag| tag.pictures().iter().any(|p| !p.data().is_empty()))
            .unwrap_or(false),
    )
}

/// Save tags without rewriting a legacy ID3v1 tag. Lofty 0.22.4 panics when
/// an ID3v1 field (30 bytes for title, artist and album) ends inside a
/// multi-byte character, for example an artist name with "·". ID3v1 cannot
/// hold cover art or long text, so write the primary tag (ID3v2 for MP3) and
/// remove the old ID3v1 tag from the file.
fn save_without_id3v1(path: &Path, tagged: &mut lofty::file::TaggedFile, what: &'static str) -> Result<()> {
    let remove_id3v1 = tagged.contains_tag_type(TagType::Id3v1)
        && tagged.tags().iter().any(|t| t.tag_type() != TagType::Id3v1);
    if remove_id3v1 {
        tagged.remove(TagType::Id3v1);
    }
    tagged.save_to_path(path, WriteOptions::default()).context(what)?;
    if remove_id3v1 {
        TagType::Id3v1.remove_from_path(path).context("remove old ID3v1 tag")?;
    }
    Ok(())
}

/// Add or replace the front cover picture only. Other tags, the audio and the
/// rest of the tag stay unchanged.
fn write_cover_art(path: &Path, data: &[u8], mime: &str) -> Result<()> {
    let mut tagged = read_tagged(path).ok_or_else(|| anyhow!("file is not valid audio"))?;
    if tagged.primary_tag().is_none() {
        let tag_type = tagged.file_type().primary_tag_type();
        let mut new_tag = Tag::new(tag_type);
        // A file with only a legacy ID3v1 tag would lose its text fields when
        // that tag is removed, so copy them into the new primary tag first.
        let keys = [
            ItemKey::TrackTitle,
            ItemKey::TrackArtist,
            ItemKey::AlbumTitle,
            ItemKey::Year,
            ItemKey::Comment,
            ItemKey::TrackNumber,
            ItemKey::Genre,
        ];
        let copied: Vec<(ItemKey, String)> = tagged
            .tags()
            .iter()
            .find(|t| t.tag_type() == TagType::Id3v1)
            .map(|old| {
                keys.iter()
                    .filter_map(|key| old.get_string(key).map(|value| (key.clone(), value.to_string())))
                    .collect()
            })
            .unwrap_or_default();
        for (key, value) in copied {
            new_tag.insert_text(key, value);
        }
        tagged.insert_tag(new_tag);
    }
    let use_primary = tagged.primary_tag().is_some();
    let tag = if use_primary { tagged.primary_tag_mut() } else { tagged.first_tag_mut() };
    let Some(tag) = tag else {
        bail!("file format has no tag that can be written");
    };
    while !tag.pictures().is_empty() {
        let _ = tag.remove_picture(0);
    }
    tag.push_picture(Picture::new_unchecked(
        PictureType::CoverFront,
        Some(picture_mime(mime)),
        None,
        data.to_vec(),
    ));
    save_without_id3v1(path, &mut tagged, "write cover art")?;
    Ok(())
}

fn write_download_tags(path: &Path, tags: &DownloadTags) -> Result<()> {
    let mut tagged = read_tagged(path).ok_or_else(|| anyhow!("file is not valid audio"))?;
    // Always write to a primary tag (for example ID3v2 on MP3), not an old
    // ID3v1-only tag that cannot hold a cover or long fields.
    if tagged.primary_tag().is_none() {
        let tag_type = tagged.file_type().primary_tag_type();
        tagged.insert_tag(Tag::new(tag_type));
    }
    {
        let use_primary = tagged.primary_tag_mut().is_some();
        let tag = if use_primary { tagged.primary_tag_mut() } else { tagged.first_tag_mut() };
        let Some(tag) = tag else {
            bail!("file format has no tag that can be written");
        };
        if !tags.title.is_empty() {
            tag.set_title(tags.title.clone());
        } else {
            tag.remove_title();
        }
        if !tags.artist.is_empty() {
            tag.set_artist(tags.artist.clone());
        } else {
            tag.remove_artist();
        }
        if !tags.album.is_empty() {
            tag.set_album(tags.album.clone());
        } else {
            tag.remove_album();
        }
        if !tags.album_artist.is_empty() {
            tag.insert_text(ItemKey::AlbumArtist, tags.album_artist.clone());
        } else {
            let _ = tag.remove_key(&ItemKey::AlbumArtist);
        }
        if !tags.genre.is_empty() {
            tag.set_genre(tags.genre.clone());
        } else {
            tag.remove_genre();
        }
        if tags.year > 0 {
            tag.set_year(tags.year);
        } else {
            tag.remove_year();
        }
        if tags.track > 0 {
            tag.set_track(tags.track);
        } else {
            tag.remove_track();
        }
        if !tags.isrc.is_empty() {
            tag.insert_text(ItemKey::Isrc, tags.isrc.clone());
        }
        if let Some((data, mime)) = &tags.cover {
            while !tag.pictures().is_empty() {
                let _ = tag.remove_picture(0);
            }
            tag.push_picture(Picture::new_unchecked(
                PictureType::CoverFront,
                Some(picture_mime(mime)),
                None,
                data.clone(),
            ));
        }
    }
    save_without_id3v1(path, &mut tagged, "write tags")?;
    Ok(())
}

