use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use parrot_agent_core::{MediaLimits, MediaRef, MediaSource, MediaStore};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum NativeMediaFormat {
    Png,
    Jpeg,
    Wav,
    /// Only for endpoints supporting video_url with a data URL.
    Mp4VideoUrl,
}

/// Configure one trusted tenant and model. The store must already be scoped
/// to this tenant. max_inline_bytes also bounds the sum of resolved bytes.
pub struct NativeMedia {
    pub(super) tenant: String,
    model: String,
    store: Arc<dyn MediaStore>,
    formats: Vec<NativeMediaFormat>,
    limits: MediaLimits,
}
fn invalid() -> ProviderError {
    ProviderError::InvalidRequest("media unavailable or invalid".into())
}

impl NativeMedia {
    pub fn new(
        tenant: &str,
        model: &str,
        store: Arc<dyn MediaStore>,
        formats: &[NativeMediaFormat],
        limits: MediaLimits,
    ) -> Result<Self, ProviderError> {
        if tenant.trim().is_empty()
            || model.trim().is_empty()
            || formats.is_empty()
            || limits.max_inline_bytes == 0
        {
            return Err(invalid());
        }
        Ok(Self {
            tenant: tenant.into(),
            model: model.into(),
            store,
            formats: formats.to_vec(),
            limits,
        })
    }
    pub(super) fn configure(&self, caps: &mut ProviderCapabilities) {
        use NativeMediaFormat::*;
        caps.image_input = self.formats.contains(&Png) || self.formats.contains(&Jpeg);
        caps.audio_input = self.formats.contains(&Wav);
        caps.video_input = self.formats.contains(&Mp4VideoUrl);
    }
    pub(super) fn admit(&self, r: &ModelRequest) -> Result<u64, ProviderError> {
        use NativeMediaFormat::*;
        if r.model != self.model {
            return Err(ProviderError::InvalidRequest("unexpected model".into()));
        }
        let mut total = 0u64;
        for message in &r.messages {
            for part in &message.parts {
                let (media, format) = match part {
                    ContentPart::Text { .. } | ContentPart::Data { .. } => continue,
                    ContentPart::Image { media, .. } if media.media_type == "image/png" => {
                        (media, Png)
                    }
                    ContentPart::Image { media, .. } if media.media_type == "image/jpeg" => {
                        (media, Jpeg)
                    }
                    ContentPart::Audio { media, .. } if media.media_type == "audio/wav" => {
                        (media, Wav)
                    }
                    ContentPart::Video { media, .. } if media.media_type == "video/mp4" => {
                        (media, Mp4VideoUrl)
                    }
                    _ => return Err(ProviderError::UnsupportedCapability("media format".into())),
                };
                if message.role != MessageRole::User || !self.formats.contains(&format) {
                    return Err(ProviderError::UnsupportedCapability(
                        "media format or role".into(),
                    ));
                }
                let size = media.size_bytes.filter(|s| *s > 0).ok_or_else(invalid)?;
                total = total.checked_add(size).ok_or_else(invalid)?;
                if total > self.limits.max_inline_bytes as u64 || media.checksum.is_none() {
                    return Err(invalid());
                }
                if let MediaSource::Inline(data) = &media.source {
                    if data.len() as u64 != size {
                        return Err(invalid());
                    }
                }
            }
        }
        Ok(total)
    }

    async fn bytes(&self, input: &MediaRef) -> Result<String, ProviderError> {
        input.validate(self.limits).map_err(|_| invalid())?;
        let resolved;
        let source = if let MediaSource::Uri { value, .. } = &input.source {
            let requested_metadata = input.authorization_metadata();
            resolved = self
                .store
                .authorize_uri(&self.tenant, value, &input.media_type, &requested_metadata)
                .await
                .map_err(|_| invalid())?;
            if resolved.media_type != input.media_type
                || resolved.size_bytes != input.size_bytes
                || resolved.checksum != input.checksum
                || (input.version.is_some() && resolved.version != input.version)
                || (input.expires_at_ms.is_some() && resolved.expires_at_ms != input.expires_at_ms)
            {
                return Err(invalid());
            }
            resolved.validate(self.limits).map_err(|_| invalid())?;
            &resolved
        } else {
            input
        };
        let reader;
        let data = match &source.source {
            MediaSource::Inline(data) => data,
            MediaSource::Reference { .. } => {
                reader = self.store.open(source).await.map_err(|_| invalid())?;
                if &reader.media != source
                    || Some(reader.data.len() as u64) != source.size_bytes
                    || Some(<[u8; 32]>::from(Sha256::digest(&reader.data))) != source.checksum
                {
                    return Err(invalid());
                }
                &reader.data
            }
            MediaSource::Uri { .. } => return Err(invalid()),
        };
        let info = probe(&input.media_type, data).ok_or_else(invalid)?;
        info.check(input, self.limits)?;
        info.check(source, self.limits)?;
        Ok(STANDARD.encode(data))
    }

    pub(super) async fn encode(&self, message: &ChatMessage) -> Result<Vec<Value>, ProviderError> {
        let mut parts = Vec::new();
        for part in &message.parts {
            parts.push(match part{
                ContentPart::Text{text}=>json!({"type":"text","text":text}),
                ContentPart::Data{value,..}=>json!({"type":"text","text":value.to_tagged_json().map_err(|_|invalid())?.to_string()}),
                ContentPart::Image{media,..}=>json!({"type":"image_url","image_url":{"url":format!("data:{};base64,{}",media.media_type,self.bytes(media).await?)}}),
                ContentPart::Audio{media,..}=>json!({"type":"input_audio","input_audio":{"data":self.bytes(media).await?,"format":"wav"}}),
                ContentPart::Video{media,..}=>json!({"type":"video_url","video_url":{"url":format!("data:video/mp4;base64,{}",self.bytes(media).await?)}}),
                ContentPart::File{..}=>return Err(invalid()),
            });
        }
        Ok(parts)
    }
}

#[derive(Default)]
struct Properties {
    size: Option<(u32, u32)>,
    duration: Option<u64>,
}
impl Properties {
    fn check(&self, media: &MediaRef, limits: MediaLimits) -> Result<(), ProviderError> {
        if media
            .width
            .zip(media.height)
            .is_some_and(|s| Some(s) != self.size)
            || media.duration_ms.is_some_and(|n| Some(n) != self.duration)
            || self
                .duration
                .is_some_and(|n| n == 0 || n > limits.max_duration_ms)
            || self.size.is_some_and(|(w, h)| {
                w == 0 || h == 0 || u64::from(w) * u64::from(h) > limits.max_pixels
            })
        {
            return Err(invalid());
        }
        Ok(())
    }
}

fn ms(ticks: u64, rate: u64) -> Option<u64> {
    if rate == 0 || ticks == 0 {
        return None;
    }
    ticks.checked_mul(1000).map(|v| v.div_ceil(rate))
}

// These are container checks, not full decoding of untrusted frames.
fn probe(mime: &str, data: &[u8]) -> Option<Properties> {
    match mime {
        "image/png" | "image/jpeg" => {
            match (mime, imagesize::image_type(data).ok()?) {
                ("image/png", imagesize::ImageType::Png)
                    if data.ends_with(b"IEND\xaeB\x60\x82")
                        && data.windows(4).any(|v| v == b"IDAT") => {}
                ("image/jpeg", imagesize::ImageType::Jpeg) if data.ends_with(&[0xff, 0xd9]) => {}
                _ => return None,
            }
            let size = imagesize::blob_size(data).ok()?;
            Some(Properties {
                size: Some((size.width.try_into().ok()?, size.height.try_into().ok()?)),
                duration: None,
            })
        }
        "audio/wav" => {
            let mut reader = hound::WavReader::new(data).ok()?;
            let spec = reader.spec();
            if spec.sample_format != hound::SampleFormat::Int
                || spec.bits_per_sample != 16
                || !(1..=2).contains(&spec.channels)
            {
                return None;
            }
            let duration = ms(reader.duration().into(), spec.sample_rate.into())?;
            let samples = reader.len();
            if samples as usize > data.len() / 2 {
                return None;
            }
            reader
                .samples::<i16>()
                .try_for_each(|sample| sample.map(drop))
                .ok()?;
            Some(Properties {
                duration: Some(duration),
                size: None,
            })
        }
        "video/mp4" => video(data),
        _ => None,
    }
}

fn video(mut data: &[u8]) -> Option<Properties> {
    use mp4parse::{SampleEntry, TrackType};
    if data.get(4..8)? != b"ftyp" || !data.windows(4).any(|v| v == b"mdat") {
        return None;
    }
    let ctx = mp4parse::read_mp4(&mut data).ok()?;
    if ctx.mvex.is_some() {
        return None;
    }
    let scale = ctx.timescale?.0;
    let mut duration = 0;
    let mut size = None;
    for track in ctx.tracks.iter() {
        let header = track.tkhd.as_ref()?;
        let timescale = track.timescale?.0;
        let samples = track
            .stts
            .as_ref()?
            .samples
            .iter()
            .try_fold(0u64, |sum, s| {
                sum.checked_add(u64::from(s.sample_count) * u64::from(s.sample_delta))
            })?;
        duration = duration
            .max(ms(header.duration, scale)?)
            .max(ms(track.duration?.0, timescale)?)
            .max(ms(samples, timescale)?);
        match track.track_type {
            TrackType::Audio => continue,
            TrackType::Video if size.is_none() => {}
            _ => return None,
        }
        let entries = &track.stsd.as_ref()?.descriptions;
        let SampleEntry::Video(entry) = entries.first()? else {
            return None;
        };
        if entries.len() != 1 || !entry.protection_info.is_empty() {
            return None;
        }
        size = Some((
            u32::from(entry.width).max(header.width.div_ceil(65536)),
            u32::from(entry.height).max(header.height.div_ceil(65536)),
        ));
    }
    Some(Properties {
        size: Some(size?),
        duration: Some(duration),
    })
}
