use zerocopy::{Immutable, IntoBytes};

const PAD_CHAR: u8 = 0x20;

/// Contains a fixed length string padded suitable for use as an NVMe ASCII string.
#[repr(transparent)]
#[derive(Clone, Copy, IntoBytes, Immutable)]
pub struct Pstr<const N: usize>([u8; N]);

impl<const N: usize> Pstr<N> {
    /// Attempts to construct a new `Pstr` from the given string.
    /// If the length is greater than `N` this will return `None`
    pub const fn try_new_from_str(str: &str) -> Option<Self> {
        if str.len() > N {
            return None;
        }

        let mut v = [0; N];
        let mut pos = 0;
        while pos < N {
            if str.len() > pos {
                v[pos] = str.as_bytes()[pos];
            } else {
                v[pos] = PAD_CHAR;
            }
            pos += 1;
        }

        Some(Self(v))
    }

    /// Constructs a new `Pstr` from the given string.
    ///
    /// # Panics
    ///
    /// This fn will panic if `str` is longer than `N` bytes.
    pub const fn new_from_str(str: &str) -> Self {
        Self::try_new_from_str(str).unwrap()
    }

    /// Constructs a new `Pstr` truncating the string to `N` bytes,
    /// and padding the remaining space if necessary.
    pub const fn new_truncate(str: &str) -> Self {
        Self::new_from_str(str.split_at(str.floor_char_boundary(N)).0)
    }

    pub const fn as_str(&self) -> &str {
        let Ok(t) = core::str::from_utf8(&self.0) else {
            panic!("String is invalid UTF-8")
        };
        t
    }
}

impl<const N: usize> AsRef<[u8; N]> for Pstr<N> {
    fn as_ref(&self) -> &[u8; N] {
        &self.0
    }
}

impl<const N: usize> core::ops::Deref for Pstr<N> {
    type Target = str;

    fn deref(&self) -> &Self::Target {
        self.as_str()
    }
}

#[cfg(test)]
mod tests {
    use crate::string::Pstr;

    #[test]
    fn string_max_length() {
        let s = Pstr::<4>::try_new_from_str("Holo").unwrap();
        assert_eq!(s.as_str(), "Holo");
    }

    #[test]
    fn string_padded() {
        let s = Pstr::<10>::try_new_from_str("Holo").unwrap();
        assert_eq!(s.as_str(), "Holo      ");
    }

    #[test]
    fn string_truncated() {
        let s = Pstr::<10>::new_truncate("Lorem ipsum dolor sit amet.");
        assert_eq!(s.as_str(), "Lorem ipsu");
    }

    #[test]
    fn string_truncated_with_pad() {
        let s = Pstr::<9>::new_truncate("𒃴𒃴𒃴𒃴𒃴𒃴𒃴𒃴𒃴");
        assert_eq!(s.as_str(), "𒃴𒃴 ");
    }
}
