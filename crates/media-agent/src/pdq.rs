use anyhow::bail;

pub const PDQ_INPUT_DIM: usize = 256;
pub const PDQ_INPUT_LEN: usize = PDQ_INPUT_DIM * PDQ_INPUT_DIM;

const DOWNSAMPLED_DIM: usize = 64;
const DCT_DIM: usize = 16;
const JAROSZ_RADIUS: usize = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PdqHash {
    pub bytes: [u8; 32],
    pub quality: u8,
}

impl PdqHash {
    pub fn to_hex(self) -> String {
        hex::encode(self.bytes)
    }
}

#[cfg_attr(not(test), allow(dead_code))]
pub fn hamming_distance(a: &[u8; 32], b: &[u8; 32]) -> u32 {
    a.iter()
        .zip(b.iter())
        .map(|(x, y)| (x ^ y).count_ones())
        .sum()
}

/// Computes Meta ThreatExchange's 256-bit PDQ perceptual hash and quality score
/// from a 256x256 8-bit grayscale luminance buffer.
pub fn compute_pdq_from_gray256(gray: &[u8]) -> anyhow::Result<PdqHash> {
    if gray.len() != PDQ_INPUT_LEN {
        bail!(
            "PDQ expects exactly {PDQ_INPUT_LEN} grayscale bytes (256x256), got {}",
            gray.len()
        );
    }

    let mut buf_a: Vec<f32> = gray.iter().map(|&v| f32::from(v)).collect();
    let mut buf_b = vec![0.0_f32; PDQ_INPUT_LEN];
    let mut tmp = vec![0.0_f32; PDQ_INPUT_LEN];

    // Two-pass Jarosz box filter (horizontal + vertical, radius 3) before 256 -> 64 decimation.
    jarosz_pass_256(&buf_a, &mut buf_b, &mut tmp);
    jarosz_pass_256(&buf_b, &mut buf_a, &mut tmp);

    // Downsample 256x256 -> 64x64 using block-center sampling.
    let mut buf64 = [0.0_f32; DOWNSAMPLED_DIM * DOWNSAMPLED_DIM];
    for r in 0..DOWNSAMPLED_DIM {
        let sr = r * 4 + 2;
        for c in 0..DOWNSAMPLED_DIM {
            let sc = c * 4 + 2;
            buf64[r * DOWNSAMPLED_DIM + c] = buf_a[sr * PDQ_INPUT_DIM + sc];
        }
    }

    // Meta PDQ image-domain quality metric (0..=100).
    let quality = compute_quality_64(&buf64);

    // 2D 16x16 DCT-II (skipping DC k=0, i.e. indices 1..=16).
    let scale = (2.0_f32 / DOWNSAMPLED_DIM as f32).sqrt();
    let mut dct_mat = [[0.0_f32; DOWNSAMPLED_DIM]; DCT_DIM];
    for (k, row) in dct_mat.iter_mut().enumerate() {
        for (j, cell) in row.iter_mut().enumerate() {
            let angle = std::f32::consts::PI / (2.0 * DOWNSAMPLED_DIM as f32)
                * (2 * j + 1) as f32
                * (k + 1) as f32;
            *cell = scale * angle.cos();
        }
    }

    let mut temp = [0.0_f32; DOWNSAMPLED_DIM * DCT_DIM];
    for r in 0..DOWNSAMPLED_DIM {
        let row_in = &buf64[r * DOWNSAMPLED_DIM..(r + 1) * DOWNSAMPLED_DIM];
        let row_out = &mut temp[r * DCT_DIM..(r + 1) * DCT_DIM];
        for k in 0..DCT_DIM {
            let basis = &dct_mat[k];
            let mut sum = 0.0_f32;
            for j in 0..DOWNSAMPLED_DIM {
                sum += row_in[j] * basis[j];
            }
            row_out[k] = sum;
        }
    }

    let mut dct = [0.0_f32; DCT_DIM * DCT_DIM];
    for kr in 0..DCT_DIM {
        let basis = &dct_mat[kr];
        for kc in 0..DCT_DIM {
            let mut sum = 0.0_f32;
            for r in 0..DOWNSAMPLED_DIM {
                sum += basis[r] * temp[r * DCT_DIM + kc];
            }
            dct[kr * DCT_DIM + kc] = sum;
        }
    }

    let mut sorted = dct;
    sorted.sort_by(f32::total_cmp);
    let median = 0.5 * (sorted[127] + sorted[128]);

    let mut bytes = [0u8; 32];
    for (i, &val) in dct.iter().enumerate() {
        if val > median {
            bytes[i / 8] |= 1u8 << (7 - (i % 8));
        }
    }

    Ok(PdqHash { bytes, quality })
}

fn jarosz_pass_256(src: &[f32], dst: &mut [f32], tmp: &mut [f32]) {
    for r in 0..PDQ_INPUT_DIM {
        let row_off = r * PDQ_INPUT_DIM;
        for c in 0..PDQ_INPUT_DIM {
            let lo = c.saturating_sub(JAROSZ_RADIUS);
            let hi = (c + JAROSZ_RADIUS).min(PDQ_INPUT_DIM - 1);
            let mut sum = 0.0_f32;
            for x in lo..=hi {
                sum += src[row_off + x];
            }
            tmp[row_off + c] = sum / (hi - lo + 1) as f32;
        }
    }

    for r in 0..PDQ_INPUT_DIM {
        let lo = r.saturating_sub(JAROSZ_RADIUS);
        let hi = (r + JAROSZ_RADIUS).min(PDQ_INPUT_DIM - 1);
        let denom = (hi - lo + 1) as f32;
        let dst_off = r * PDQ_INPUT_DIM;
        for c in 0..PDQ_INPUT_DIM {
            let mut sum = 0.0_f32;
            for y in lo..=hi {
                sum += tmp[y * PDQ_INPUT_DIM + c];
            }
            dst[dst_off + c] = sum / denom;
        }
    }
}

fn compute_quality_64(buf64: &[f32; DOWNSAMPLED_DIM * DOWNSAMPLED_DIM]) -> u8 {
    let mut gradient_sum: u32 = 0;

    for r in 0..DOWNSAMPLED_DIM {
        for c in 0..(DOWNSAMPLED_DIM - 1) {
            let grad =
                (buf64[r * DOWNSAMPLED_DIM + c] - buf64[r * DOWNSAMPLED_DIM + c + 1]).abs();
            gradient_sum += (grad * 100.0 / 255.0).trunc() as u32;
        }
    }

    for r in 0..(DOWNSAMPLED_DIM - 1) {
        for c in 0..DOWNSAMPLED_DIM {
            let grad =
                (buf64[r * DOWNSAMPLED_DIM + c] - buf64[(r + 1) * DOWNSAMPLED_DIM + c]).abs();
            gradient_sum += (grad * 100.0 / 255.0).trunc() as u32;
        }
    }

    (gradient_sum / 90).min(100) as u8
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_textured_scene_a() -> Vec<u8> {
        let mut img = vec![0u8; PDQ_INPUT_LEN];
        for r in 0..PDQ_INPUT_DIM {
            for c in 0..PDQ_INPUT_DIM {
                let x = c as f32 / PDQ_INPUT_DIM as f32;
                let y = r as f32 / PDQ_INPUT_DIM as f32;
                let mut val = 128.0
                    + 50.0 * (x * std::f32::consts::TAU * 2.0 + 0.3).sin()
                    + 45.0 * (y * std::f32::consts::TAU * 3.0 - 0.7).cos()
                    + 30.0 * ((x + y) * std::f32::consts::TAU * 5.0).sin();
                // Add an asymmetric bright rectangle and dark circle for rich structure.
                if (40..120).contains(&r) && (130..220).contains(&c) {
                    val += 55.0;
                }
                let dx = c as f32 - 75.0;
                let dy = r as f32 - 180.0;
                if dx * dx + dy * dy < 38.0 * 38.0 {
                    val -= 65.0;
                }
                img[r * PDQ_INPUT_DIM + c] = val.clamp(0.0, 255.0) as u8;
            }
        }
        img
    }

    fn make_textured_scene_b() -> Vec<u8> {
        let mut img = vec![0u8; PDQ_INPUT_LEN];
        for r in 0..PDQ_INPUT_DIM {
            for c in 0..PDQ_INPUT_DIM {
                let x = c as f32 / PDQ_INPUT_DIM as f32;
                let y = r as f32 / PDQ_INPUT_DIM as f32;
                let mut val = 120.0
                    + 60.0 * ((x * 4.0 - y * 2.0) * std::f32::consts::TAU).cos()
                    + 50.0 * ((x * x + y * y).sqrt() * std::f32::consts::TAU * 4.0).sin();
                if (150..240).contains(&r) && (20..110).contains(&c) {
                    val += 70.0;
                }
                img[r * PDQ_INPUT_DIM + c] = val.clamp(0.0, 255.0) as u8;
            }
        }
        img
    }

    #[test]
    fn identical_textured_image_has_zero_distance_and_high_quality() {
        let img = make_textured_scene_a();
        let h1 = compute_pdq_from_gray256(&img).expect("valid 256x256 input");
        let h2 = compute_pdq_from_gray256(&img).expect("valid 256x256 input");

        assert_eq!(hamming_distance(&h1.bytes, &h2.bytes), 0);
        assert!(h1.quality >= 50, "expected quality >= 50, got {}", h1.quality);
        assert_eq!(h1.to_hex().len(), 64);
    }

    #[test]
    fn solid_image_scores_zero_quality() {
        let solid = vec![128u8; PDQ_INPUT_LEN];
        let hash = compute_pdq_from_gray256(&solid).expect("valid solid input");
        assert_eq!(hash.quality, 0);
    }

    #[test]
    fn brightness_shift_noise_and_blur_stay_close() {
        let orig = make_textured_scene_a();
        let h_orig = compute_pdq_from_gray256(&orig).expect("orig hash");

        // Brightness shift + deterministic low-amplitude noise.
        let shifted_noisy: Vec<u8> = orig
            .iter()
            .enumerate()
            .map(|(i, &v)| {
                let noise = ((i.wrapping_mul(2654435761) >> 24) as i16 % 9) - 4;
                (i16::from(v) + 18 + noise).clamp(0, 255) as u8
            })
            .collect();
        let h_noisy = compute_pdq_from_gray256(&shifted_noisy).expect("noisy hash");
        let dist_noisy = hamming_distance(&h_orig.bytes, &h_noisy.bytes);
        assert!(
            dist_noisy <= 20,
            "expected noisy/shifted distance <= 20, got {dist_noisy}"
        );

        // 3x3 box blur variant.
        let mut blurred = vec![0u8; PDQ_INPUT_LEN];
        for r in 0..PDQ_INPUT_DIM {
            for c in 0..PDQ_INPUT_DIM {
                let mut sum: u32 = 0;
                let mut cnt: u32 = 0;
                for dr in r.saturating_sub(1)..=(r + 1).min(PDQ_INPUT_DIM - 1) {
                    for dc in c.saturating_sub(1)..=(c + 1).min(PDQ_INPUT_DIM - 1) {
                        sum += u32::from(orig[dr * PDQ_INPUT_DIM + dc]);
                        cnt += 1;
                    }
                }
                blurred[r * PDQ_INPUT_DIM + c] = (sum / cnt) as u8;
            }
        }
        let h_blur = compute_pdq_from_gray256(&blurred).expect("blur hash");
        let dist_blur = hamming_distance(&h_orig.bytes, &h_blur.bytes);
        assert!(
            dist_blur <= 20,
            "expected blurred distance <= 20, got {dist_blur}"
        );
    }

    #[test]
    fn unrelated_patterns_have_large_hamming_distance() {
        let a = make_textured_scene_a();
        let b = make_textured_scene_b();
        let ha = compute_pdq_from_gray256(&a).expect("hash a");
        let hb = compute_pdq_from_gray256(&b).expect("hash b");
        let dist = hamming_distance(&ha.bytes, &hb.bytes);
        assert!(dist > 60, "expected unrelated distance > 60, got {dist}");
    }

    #[test]
    fn rejects_invalid_buffer_length() {
        let err = compute_pdq_from_gray256(&[0u8; 100]);
        assert!(err.is_err());
    }
}
