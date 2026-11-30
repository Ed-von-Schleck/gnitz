use super::*;

#[test]
fn every_descriptor_shape_roundtrips() {
    let two_indexes = vec![
        RelIndex {
            cols: PkColList::from_slice(&[1]),
            is_unique: true,
        },
        RelIndex {
            cols: PkColList::from_slice(&[2, 0, 1]),
            is_unique: false,
        },
    ];
    let child = |child, on_delete, schema: &str, name: &str| FkChild {
        child,
        fk_col: 2,
        parent_col: 0,
        on_delete,
        schema: schema.into(),
        name: name.into(),
    };
    let reach = [
        TxnReach::default(),
        TxnReach {
            children: vec![
                child(70, FkAction::Cascade, "s", "c"),
                child(70, FkAction::Cascade, "s", "c"),
                child(71, FkAction::Restrict, "", ""),
            ],
            reads: vec![3, 9],
            cascaded_from: vec![u64::MAX],
        },
    ];
    for &class in RelClass::ALL {
        for (pk_repeats, serial) in [(false, false), (true, false), (false, true), (true, true)] {
            for (indexes, schema) in [(vec![], &b""[..]), (two_indexes.clone(), b"record")] {
                for reach in reach.clone() {
                    let d = RelDescriptorBlob {
                        class,
                        pk_repeats,
                        serial,
                        indexes: indexes.clone(),
                        schema,
                        reach,
                    };
                    assert_eq!(RelDescriptorBlob::decode(&d.encode()), Ok(d.clone()), "{d:?}");
                }
            }
        }
    }
}

/// Every decode guard, against the forgery that trips it; and a blob cut
/// anywhere fails as a rel descriptor.
#[test]
fn each_decode_guard_rejects_its_own_forgery() {
    let base_desc = RelDescriptorBlob {
        class: RelClass::Table,
        pk_repeats: false,
        serial: false,
        indexes: vec![RelIndex {
            cols: PkColList::from_slice(&[0]),
            is_unique: false,
        }],
        schema: &[],
        reach: TxnReach {
            children: vec![FkChild {
                child: 7,
                fk_col: 1,
                parent_col: 0,
                on_delete: FkAction::Cascade,
                schema: "s".into(),
                name: "c".into(),
            }],
            ..TxnReach::default()
        },
    };
    let base = base_desc.encode();
    // The first index entry: its packed column list, then its uniqueness byte,
    // after the class, the two flags and the list's 2-byte count.
    let ix = 5;
    // The child's name's one byte, ahead of the two empty lists' counts; its
    // ON DELETE byte ahead of its two one-byte names and their 4-byte lengths.
    let child_name = base.len() - 4 - 1;
    let on_delete = child_name - 4 - 1 - 4 - 1;
    let forge = |f: &dyn Fn(&mut Vec<u8>)| {
        let mut b = base.clone();
        f(&mut b);
        b
    };

    // (what, blob, the message that must name it)
    let cases: &[(&str, Vec<u8>, &str)] = &[
        (
            "unknown class",
            forge(&|b| b[0] = crate::outside(RelClass::from_wire)),
            "unknown RelClass",
        ),
        ("pk_repeats byte 2", forge(&|b| b[1] = 2), "neither 0 nor 1"),
        ("serial byte 2", forge(&|b| b[2] = 2), "neither 0 nor 1"),
        ("trailing byte", forge(&|b| b.push(0)), "trailing"),
        // The list's own rules are `PkColList`'s; one shows the decode
        // routes the word through it.
        (
            "empty index list",
            forge(&|b| crate::write_u64_le(b, ix, 0)),
            "column list must name at least one column",
        ),
        ("is_unique byte 2", forge(&|b| b[ix + 8] = 2), "neither 0 nor 1"),
        ("a child name not UTF-8", forge(&|b| b[child_name] = 0xff), "UTF-8"),
        (
            "unknown ON DELETE",
            forge(&|b| b[on_delete] = crate::outside(FkAction::from_wire)),
            "unknown FkAction",
        ),
    ];
    for (what, bytes, want) in cases {
        let err = RelDescriptorBlob::decode(bytes).expect_err(what);
        assert!(err.contains(want), "{what}: {err:?} does not name {want:?}");
    }
    for cut in 0..base.len() {
        let err = RelDescriptorBlob::decode(&base[..cut]).unwrap_err();
        assert!(err.starts_with("rel descriptor:"), "a {cut}-byte prefix: {err}");
    }
}
