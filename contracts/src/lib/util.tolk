@pure
fun maxInt(): int
    asm "256 PUSHPOW2DEC"

@inline_ref
fun cell?.hashEq(self, expectedVsetHash: int): bool {
    if (self == null) {
        return false;
    } else {
        return expectedVsetHash == self.hash();
    }
}

/// Returns the first `0 ≤ bits ≤ 1023` bits and first `0 ≤ refs ≤ 4` references of a slice.
@pure
fun slice.getFirstBitsAndRefs(self, bits: int, refs: int): slice
    asm "SCUTFIRST"

@pure
fun slice.getFirstAny<T>(self): slice {
    val original = self;
    var cs = self;
    var (bits, refs) = cs.remainingBitsAndRefsCount();
    cs.loadAny<T>();
    val (tailBits, tailRefs) = cs.remainingBitsAndRefsCount();
    return original.getFirstBitsAndRefs(bits - tailBits, refs - tailRefs);
}

/// The 8 canonical torsion points and 6 alternate encodings accepted by the
/// legacy Ed25519 verifier. A signature by any of these keys is forgeable.
fun isSmallOrderEd25519Key(pubkey: int): bool {
    return pubkey == 0x0100000000000000000000000000000000000000000000000000000000000000 ||
        pubkey == 0xc7176a703d4dd84fba3c0b760d10670f2a2053fa2c39ccc64ec7fd7792ac037a ||
        pubkey == 0x0000000000000000000000000000000000000000000000000000000000000080 ||
        pubkey == 0x26e8958fc2b227b045c3f489f2ef98f0d5dfac05d3c63339b13802886d53fc05 ||
        pubkey == 0xecffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f ||
        pubkey == 0x26e8958fc2b227b045c3f489f2ef98f0d5dfac05d3c63339b13802886d53fc85 ||
        pubkey == 0 ||
        pubkey == 0xc7176a703d4dd84fba3c0b760d10670f2a2053fa2c39ccc64ec7fd7792ac03fa ||
        pubkey == 0xedffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f ||
        pubkey == 0xedffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff ||
        pubkey == 0xeeffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f ||
        pubkey == 0xeeffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff ||
        pubkey == 0x0100000000000000000000000000000000000000000000000000000000000080 ||
        pubkey == 0xecffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff;
}
