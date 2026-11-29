use super::*;
use std::collections::HashSet;

const REG: u32 = fsops::TYPE_REG;
const DIR: u32 = fsops::TYPE_DIR;

fn vol(n: &str) -> AnchorKey {
    AnchorKey::Volume(n.into())
}

fn dummy_target() -> AnchorTarget {
    let fd = fsops::open_root_dir(std::path::Path::new("/")).unwrap();
    AnchorTarget {
        fd: Arc::new(fd),
        pidfd: None,
        instance_tag: None,
    }
}

fn tagged_target(tag: &str) -> AnchorTarget {
    let fd = fsops::open_root_dir(std::path::Path::new("/")).unwrap();
    AnchorTarget {
        fd: Arc::new(fd),
        pidfd: None,
        instance_tag: Some(tag.into()),
    }
}

fn lru_ids(n: &Nodes) -> Vec<Id> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    let mut cur = n.lru_head;
    while let Some(id) = cur {
        assert!(seen.insert(id), "cycle in leaf_lru at {id}");
        out.push(id);
        cur = n.nodes.get(&id).and_then(|node| node.next);
    }
    out
}

fn assert_invariants(n: &Nodes) {
    for (&parent_id, children) in &n.children_of {
        assert!(
            !children.is_empty(),
            "empty children_of entry for parent {parent_id}"
        );
        let parent_node = n
            .nodes
            .get(&parent_id)
            .unwrap_or_else(|| panic!("dangling parent {parent_id} in children_of"));
        assert!(
            matches!(parent_node.kind, Kind::Anchor { .. } | Kind::Child { .. }),
            "unexpected parent kind for {parent_id} in children_of"
        );
        for &cid in children {
            let child = n
                .nodes
                .get(&cid)
                .unwrap_or_else(|| panic!("dangling child {cid} in children_of[{parent_id}]"));
            match &child.kind {
                Kind::Child { parent, .. } => assert_eq!(
                    *parent, parent_id,
                    "child {cid} parent mismatch vs children_of[{parent_id}]"
                ),
                other => panic!("non-child {cid} ({other:?}) in children_of[{parent_id}]"),
            }
        }
    }

    for (&id, node) in &n.nodes {
        match &node.kind {
            Kind::Child {
                anchor,
                parent,
                name,
            } => {
                assert!(
                    matches!(
                        n.nodes.get(anchor).map(|a| &a.kind),
                        Some(Kind::Anchor { .. })
                    ),
                    "child {id} has missing/non-anchor {anchor}"
                );
                assert!(
                    matches!(
                        n.nodes.get(parent).map(|p| &p.kind),
                        Some(Kind::Anchor { .. } | Kind::Child { .. })
                    ),
                    "child {id} has invalid parent {parent}"
                );
                assert!(
                    n.children_of
                        .get(parent)
                        .is_some_and(|set| set.contains(&id)),
                    "child {id} missing from children_of[{parent}]"
                );
                assert_eq!(
                    n.by_path
                        .get(anchor)
                        .and_then(|pm| pm.get(&(*parent, name.clone()))),
                    Some(&id),
                    "child {id} missing from by_path[{anchor}]"
                );
            }
            Kind::Anchor { key, .. } => {
                assert_eq!(
                    n.anchors.get(key),
                    Some(&id),
                    "anchor {id} missing from anchors map"
                );
            }
            Kind::Virtual(_) | Kind::VirtualFile(_) => {
                panic!("virtual node {id} unexpectedly stored in dynamic nodes map");
            }
        }
    }

    for (key, &id) in &n.anchors {
        let node = n
            .nodes
            .get(&id)
            .unwrap_or_else(|| panic!("dangling anchor {id} in anchors"));
        match &node.kind {
            Kind::Anchor { key: node_key, .. } => assert_eq!(node_key, key),
            other => panic!("anchors[{key:?}] points to non-anchor {other:?}"),
        }
    }

    for (&anchor_id, pm) in &n.by_path {
        assert!(
            matches!(
                n.nodes.get(&anchor_id).map(|a| &a.kind),
                Some(Kind::Anchor { .. })
            ),
            "by_path contains retired/missing anchor {anchor_id}"
        );
        for ((p, name), &cid) in pm {
            let child = n
                .nodes
                .get(&cid)
                .unwrap_or_else(|| panic!("dangling {cid} in by_path[{anchor_id}]"));
            match &child.kind {
                Kind::Child {
                    anchor,
                    parent,
                    name: cname,
                } => {
                    assert_eq!(*anchor, anchor_id);
                    assert_eq!(parent, p);
                    assert_eq!(cname, name);
                }
                other => panic!("non-child {other:?} in by_path[{anchor_id}]"),
            }
        }
    }

    for (&anchor_id, im) in &n.by_ident {
        assert!(
            matches!(
                n.nodes.get(&anchor_id).map(|a| &a.kind),
                Some(Kind::Anchor { .. })
            ),
            "by_ident contains retired/missing anchor {anchor_id}"
        );
        for (&(ftype, ident), &cid) in im {
            let child = n
                .nodes
                .get(&cid)
                .unwrap_or_else(|| panic!("dangling {cid} in by_ident[{anchor_id}]"));
            assert_eq!(child.ftype, ftype);
            assert_eq!(child.ident, ident);
            match child.kind {
                Kind::Child { anchor, .. } => assert_eq!(anchor, anchor_id),
                _ => panic!("non-child {cid} in by_ident[{anchor_id}]"),
            }
        }
    }

    // Verify leaf_lru forward, backward, and exact leaf membership.
    let mut forward = Vec::new();
    let mut in_lru = HashSet::new();
    let mut prev = None;
    let mut cur = n.lru_head;
    while let Some(id) = cur {
        assert!(in_lru.insert(id), "cycle in leaf_lru at {id}");
        let node = n
            .nodes
            .get(&id)
            .unwrap_or_else(|| panic!("dangling node {id} in leaf_lru"));
        assert_eq!(node.prev, prev, "bad prev link on {id}");
        assert!(
            matches!(node.kind, Kind::Child { .. }),
            "non-child {id} in leaf_lru"
        );
        assert!(
            !n.children_of.contains_key(&id),
            "non-leaf {id} in leaf_lru"
        );
        forward.push(id);
        prev = Some(id);
        cur = node.next;
    }
    assert_eq!(prev, n.lru_tail, "lru_tail mismatch");

    let mut backward = Vec::new();
    let mut next = None;
    let mut cur = n.lru_tail;
    let mut seen_back = HashSet::new();
    while let Some(id) = cur {
        assert!(seen_back.insert(id), "cycle walking leaf_lru backward");
        let node = n.nodes.get(&id).unwrap();
        assert_eq!(node.next, next, "bad next link on {id}");
        backward.push(id);
        next = Some(id);
        cur = node.prev;
    }
    assert_eq!(next, n.lru_head, "backward lru_head mismatch");
    backward.reverse();
    assert_eq!(forward, backward, "leaf_lru forward != backward");

    for (&id, node) in &n.nodes {
        let should_be_in_lru =
            matches!(node.kind, Kind::Child { .. }) && !n.children_of.contains_key(&id);
        assert_eq!(
            in_lru.contains(&id),
            should_be_in_lru,
            "leaf_lru membership mismatch for {id}"
        );
        if !should_be_in_lru {
            assert!(
                node.prev.is_none() && node.next.is_none(),
                "non-leaf {id} has stale LRU links"
            );
        }
    }
}

#[test]
fn virtual_handles_survive_restarts() {
    let a = Nodes::new(7);
    let b = Nodes::new(8);
    let h = a.handle(VDir::Volumes.id());
    assert_eq!(&h[..8], &[0; 8]);
    assert_eq!(b.resolve(&h), Ok(VDir::Volumes.id()));
    assert_eq!(b.resolve(&[0; 15]), Err(HandleError::Bad));
    let mut bad = [0u8; 16];
    bad[15] = 99;
    assert_eq!(b.resolve(&bad), Err(HandleError::Bad));
    assert_invariants(&a);
    assert_invariants(&b);
}

#[test]
fn dynamic_handles_are_per_instance() {
    let mut a = Nodes::new(7);
    let (v, h) = a.anchor(vol("db"), dummy_target(), (1, 2), DIR);
    assert_eq!(a.resolve(&h), Ok(v));
    assert_eq!(Nodes::new(8).resolve(&h), Err(HandleError::Stale));
    a.forget(v); // anchors are not forgotten via Child forget
    assert_eq!(a.resolve(&h), Ok(v));
    assert_invariants(&a);
}

#[test]
fn paths_rebuild_through_parents() {
    let mut n = Nodes::new(1);
    let (v, _) = n.anchor(vol("db"), dummy_target(), (1, 2), DIR);
    let (d, _) = n.child(v, b"dir", DIR, (1, 3), 2).unwrap();
    let (f, _) = n.child(d, b"file", REG, (1, 4), 1).unwrap();
    let p = n.path(f).unwrap();
    assert_eq!(p.anchor, v);
    assert_eq!(p.names, vec![b"dir".to_vec(), b"file".to_vec()]);
    assert_eq!(n.path(v).unwrap().names, Vec::<Vec<u8>>::new());
    assert!(n.path(VDir::Root.id()).is_none());
    assert_eq!(n.parent(f), Some(d));
    assert_eq!(n.parent(v), Some(VDir::Volumes.id()));
    assert_eq!(n.parent(VDir::Volumes.id()), Some(VDir::Docker.id()));
    assert_eq!(n.parent(VDir::Root.id()), Some(VDir::Root.id()));
    assert_invariants(&n);
}

#[test]
fn same_inode_keeps_its_node_and_follows_renames() {
    let mut n = Nodes::new(1);
    let (v, _) = n.anchor(vol("a"), dummy_target(), (1, 1), DIR);
    let (d1, _) = n.child(v, b"d1", DIR, (1, 2), 2).unwrap();
    let (d2, _) = n.child(v, b"d2", DIR, (1, 3), 2).unwrap();
    let (f, _) = n.child(d1, b"f", REG, (1, 4), 1).unwrap();
    // Renamed by someone else and looked up again under the new name.
    assert_eq!(n.child(d2, b"g", REG, (1, 4), 1).unwrap().0, f);
    assert_eq!(
        n.path(f).unwrap().names,
        vec![b"d2".to_vec(), b"g".to_vec()]
    );
    // A rename we made moves the whole subtree.
    n.moved_child(v, b"d2", d1, b"inner", DIR, (1, 3));
    assert_eq!(
        n.path(f).unwrap().names,
        vec![b"d1".to_vec(), b"inner".to_vec(), b"g".to_vec()]
    );
    assert_eq!(n.parent(d2), Some(d1));
    assert_invariants(&n);
}

#[test]
fn moves_that_would_make_cycles_are_ignored() {
    let mut n = Nodes::new(1);
    let (v, _) = n.anchor(vol("a"), dummy_target(), (1, 1), DIR);
    let (d, _) = n.child(v, b"d", DIR, (1, 2), 2).unwrap();
    let (sub, _) = n.child(d, b"sub", DIR, (1, 3), 2).unwrap();
    // `d` seen again inside its own subtree (a bind mount of itself).
    assert_eq!(n.child(sub, b"again", DIR, (1, 2), 2).unwrap().0, d);
    assert_eq!(n.path(d).unwrap().names, vec![b"d".to_vec()]);
    n.moved_child(v, b"d", sub, b"x", DIR, (1, 2));
    assert_eq!(n.path(d).unwrap().names, vec![b"d".to_vec()]);
    assert_invariants(&n);
}

#[test]
fn recreating_anchor_retires_old_handles() {
    let mut n = Nodes::new(1);
    let (v1, hv1) = n.anchor(vol("data"), dummy_target(), (1, 9), DIR);
    let (d1, hd1) = n.child(v1, b"sub", DIR, (1, 11), 2).unwrap();
    let (_, hf1) = n.child(d1, b"file", REG, (1, 12), 1).unwrap();

    // Recreating volume with a new inode retires v1 and all its children.
    let (v2, hv2) = n.anchor(vol("data"), dummy_target(), (1, 10), DIR);
    assert_ne!(v2, v1);
    assert_ne!(hv2, hv1);
    assert_eq!(n.resolve(&hv1), Err(HandleError::Stale));
    assert_eq!(n.resolve(&hd1), Err(HandleError::Stale));
    assert_eq!(n.resolve(&hf1), Err(HandleError::Stale));
    assert_eq!(n.resolve(&hv2), Ok(v2));

    // Recreating container with same inode but new instance_tag also retires old anchor.
    let (c1, hc1) = n.anchor(
        AnchorKey::Container("web".into()),
        tagged_target("id-old"),
        (2, 1),
        DIR,
    );
    let (_, hcf1) = n.child(c1, b"app", REG, (2, 2), 1).unwrap();
    let (c2, hc2) = n.anchor(
        AnchorKey::Container("web".into()),
        tagged_target("id-new"),
        (2, 1),
        DIR,
    );
    assert_ne!(c2, c1);
    assert_ne!(hc2, hc1);
    assert_eq!(n.resolve(&hc1), Err(HandleError::Stale));
    assert_eq!(n.resolve(&hcf1), Err(HandleError::Stale));
    assert_eq!(n.resolve(&hc2), Ok(c2));
    assert_invariants(&n);
}

#[test]
fn by_ident_isolated_across_anchors_and_hard_links() {
    let mut n = Nodes::new(1);
    let (v, hv) = n.anchor(vol("data"), dummy_target(), (1, 9), DIR);
    let (c, hc) = n.anchor(
        AnchorKey::Container("web".into()),
        tagged_target("cid-1"),
        (2, 1),
        DIR,
    );
    // Container mounts the volume at /data: must NOT reuse volume anchor Id!
    let (c_data, hc_data) = n.child(c, b"data", DIR, (1, 9), 2).unwrap();
    assert_ne!(c_data, v);
    assert_eq!(n.parent(c_data), Some(c));
    assert!(matches!(n.kind(v), Some(Kind::Anchor { .. })));

    // Retiring container leaves volume intact.
    n.retire_anchor_id(c);
    assert_eq!(n.resolve(&hc), Err(HandleError::Stale));
    assert_eq!(n.resolve(&hc_data), Err(HandleError::Stale));
    assert_eq!(n.resolve(&hv), Ok(v));

    // Hard links (nlink > 1) keep independent (parent, name) entries.
    let (a, ha) = n.child(v, b"a", REG, (1, 50), 2).unwrap();
    let (b, hb) = n.child(v, b"b", REG, (1, 50), 2).unwrap();
    assert_ne!(a, b);
    n.forget_child(v, b"b");
    assert_eq!(n.resolve(&hb), Err(HandleError::Stale));
    assert_eq!(n.resolve(&ha), Ok(a));

    // Same (dev, ino) reused with a different ftype retires old node.
    let (f, hf) = n.child(v, b"reused", REG, (1, 99), 1).unwrap();
    let (d, hd) = n.child(v, b"reused", DIR, (1, 99), 2).unwrap();
    assert_ne!(f, d);
    assert_eq!(n.resolve(&hf), Err(HandleError::Stale));
    assert_eq!(n.resolve(&hd), Ok(d));
    assert_invariants(&n);
}

#[test]
fn forgotten_and_orphaned_nodes() {
    let mut n = Nodes::new(1);
    let (v, _) = n.anchor(vol("a"), dummy_target(), (1, 1), DIR);
    let (f, h) = n.child(v, b"f", REG, (1, 2), 1).unwrap();
    assert_eq!(n.resolve(&h), Ok(f));
    n.forget_child(v, b"f");
    assert_eq!(n.resolve(&h), Err(HandleError::Stale));
    assert_eq!(n.child(999, b"x", REG, (1, 5), 1), None);
    assert_invariants(&n);
}

#[test]
fn leaf_lru_evicts_leaves_without_breaking_parents_or_anchors() {
    let mut n = Nodes::with_capacity(1, 4);
    let (v, hv) = n.anchor(vol("a"), dummy_target(), (1, 1), DIR);
    let (d, hd) = n.child(v, b"d", DIR, (1, 2), 2).unwrap();
    let (_, hf1) = n.child(d, b"f1", REG, (1, 3), 1).unwrap();
    let (f2, hf2) = n.child(v, b"f2", REG, (1, 4), 1).unwrap();
    assert_eq!(n.len(), 4);

    // Inserting f3 evicts oldest leaf f1, leaving anchor v, interior dir d, f2, and f3 valid.
    let (f3, hf3) = n.child(v, b"f3", REG, (1, 5), 1).unwrap();
    assert_eq!(n.len(), 4);
    assert_eq!(n.instance(), 1);
    assert_eq!(n.resolve(&hf1), Err(HandleError::Stale));
    assert_eq!(n.resolve(&hv), Ok(v));
    assert_eq!(n.resolve(&hd), Ok(d));
    assert_eq!(n.resolve(&hf2), Ok(f2));
    assert_eq!(n.resolve(&hf3), Ok(f3));
    assert_eq!(n.resolve(&n.handle(VDir::Root.id())), Ok(VDir::Root.id()));
    assert_invariants(&n);
}

#[test]
fn subtree_forget_and_type_replacement_return_parent_to_leaf_lru() {
    let mut n = Nodes::new(1);
    let (v, _) = n.anchor(vol("a"), dummy_target(), (1, 1), DIR);
    let (d, hd) = n.child(v, b"d", DIR, (1, 2), 2).unwrap();
    let (sub, hsub) = n.child(d, b"sub", DIR, (1, 3), 2).unwrap();
    let (deep, hdeep) = n.child(sub, b"deep", DIR, (1, 4), 2).unwrap();
    let (_, hf) = n.child(deep, b"f", REG, (1, 5), 1).unwrap();
    assert!(!lru_ids(&n).contains(&d));
    assert!(!lru_ids(&n).contains(&sub));
    assert_invariants(&n);

    // Forgetting `sub` recursively removes `sub`, `deep`, and `f`; `d` becomes a leaf again.
    n.forget_child(d, b"sub");
    assert_eq!(n.resolve(&hsub), Err(HandleError::Stale));
    assert_eq!(n.resolve(&hdeep), Err(HandleError::Stale));
    assert_eq!(n.resolve(&hf), Err(HandleError::Stale));
    assert_eq!(n.resolve(&hd), Ok(d));
    assert!(lru_ids(&n).contains(&d));
    assert!(!n.children_of.contains_key(&d));
    assert_invariants(&n);

    // Build nested dir under `d`, then replace `d` via type mismatch in `child()`.
    let (sub2, hsub2) = n.child(d, b"sub2", DIR, (1, 6), 2).unwrap();
    let (_, hf2) = n.child(sub2, b"f2", REG, (1, 7), 1).unwrap();
    let (d_reg, hd_reg) = n.child(v, b"d", REG, (1, 8), 1).unwrap();
    assert_ne!(d_reg, d);
    assert_eq!(n.resolve(&hd), Err(HandleError::Stale));
    assert_eq!(n.resolve(&hsub2), Err(HandleError::Stale));
    assert_eq!(n.resolve(&hf2), Err(HandleError::Stale));
    assert_eq!(n.resolve(&hd_reg), Ok(d_reg));
    assert_invariants(&n);
}

#[test]
fn same_directory_rename_preserves_sole_child_parent_lru_state() {
    let mut n = Nodes::new(1);
    let (v, _) = n.anchor(vol("a"), dummy_target(), (1, 1), DIR);
    let (d, _) = n.child(v, b"d", DIR, (1, 2), 2).unwrap();
    let (f, _) = n.child(d, b"f", REG, (1, 3), 1).unwrap();
    assert!(!lru_ids(&n).contains(&d));
    assert_eq!(lru_ids(&n), vec![f]);

    // `moved_child` within the same parent directory (`from == to`).
    n.moved_child(d, b"f", d, b"g", REG, (1, 3));
    assert_eq!(n.path(f).unwrap().names, vec![b"d".to_vec(), b"g".to_vec()]);
    assert!(!lru_ids(&n).contains(&d));
    assert_eq!(lru_ids(&n), vec![f]);
    assert_invariants(&n);

    // No-op rename (`from == to`, `fname == tname`).
    n.moved_child(d, b"g", d, b"g", REG, (1, 3));
    assert_eq!(n.path(f).unwrap().names, vec![b"d".to_vec(), b"g".to_vec()]);
    assert!(!lru_ids(&n).contains(&d));
    assert_invariants(&n);

    // External same-directory rename matched via `by_ident` (`old_parent == parent`).
    assert_eq!(n.child(d, b"h", REG, (1, 3), 1).unwrap().0, f);
    assert_eq!(n.path(f).unwrap().names, vec![b"d".to_vec(), b"h".to_vec()]);
    assert!(!lru_ids(&n).contains(&d));
    assert_eq!(lru_ids(&n), vec![f]);
    assert_invariants(&n);
}

#[test]
fn cross_anchor_moved_child_rehomes_descendants_and_survives_source_retire() {
    let mut n = Nodes::new(1);
    let (a1, ha1) = n.anchor(vol("v1"), dummy_target(), (1, 1), DIR);
    let (a2, ha2) = n.anchor(vol("v2"), dummy_target(), (2, 1), DIR);
    let (keep, hkeep) = n.child(a1, b"keep", REG, (1, 2), 1).unwrap();
    let (dir, hdir) = n.child(a1, b"dir", DIR, (1, 3), 2).unwrap();
    let (sub, hsub) = n.child(dir, b"sub", DIR, (1, 4), 2).unwrap();
    let (file, hfile) = n.child(sub, b"file", REG, (1, 5), 1).unwrap();
    assert_invariants(&n);

    n.moved_child(a1, b"dir", a2, b"moved_dir", DIR, (1, 3));
    assert_invariants(&n);

    let p_dir = n.path(dir).unwrap();
    assert_eq!(p_dir.anchor, a2);
    assert_eq!(p_dir.names, vec![b"moved_dir".to_vec()]);

    let p_file = n.path(file).unwrap();
    assert_eq!(p_file.anchor, a2);
    assert_eq!(
        p_file.names,
        vec![b"moved_dir".to_vec(), b"sub".to_vec(), b"file".to_vec()]
    );

    // `by_ident` entries moved from `a1` to `a2`.
    assert_eq!(n.child(a2, b"moved_dir", DIR, (1, 3), 2).unwrap().0, dir);
    assert_eq!(n.child(dir, b"sub", DIR, (1, 4), 2).unwrap().0, sub);
    assert_eq!(n.child(sub, b"file", REG, (1, 5), 1).unwrap().0, file);
    assert_invariants(&n);

    // Retiring `a1` invalidates `keep` and `a1`, leaving `a2` and moved subtree intact.
    n.retire_anchor_id(a1);
    assert_eq!(n.resolve(&ha1), Err(HandleError::Stale));
    assert_eq!(n.resolve(&hkeep), Err(HandleError::Stale));
    assert_eq!(n.resolve(&ha2), Ok(a2));
    assert_eq!(n.resolve(&hdir), Ok(dir));
    assert_eq!(n.resolve(&hsub), Ok(sub));
    assert_eq!(n.resolve(&hfile), Ok(file));
    assert_eq!(n.resolve(&n.handle(keep)), Err(HandleError::Stale));
    assert_invariants(&n);

    // Retiring `a2` invalidates the moved subtree and cleans `children_of`.
    n.retire_anchor_id(a2);
    assert_eq!(n.resolve(&ha2), Err(HandleError::Stale));
    assert_eq!(n.resolve(&hdir), Err(HandleError::Stale));
    assert_eq!(n.resolve(&hsub), Err(HandleError::Stale));
    assert_eq!(n.resolve(&hfile), Err(HandleError::Stale));
    assert!(n.is_empty());
    assert!(n.children_of.is_empty());
    assert_invariants(&n);
}

#[test]
fn moved_child_displaced_ancestor_of_source_does_not_leak_target_from_lru() {
    let mut n = Nodes::new(1);
    let (v, _) = n.anchor(vol("a"), dummy_target(), (1, 1), DIR);
    let (to, hto) = n.child(v, b"to", DIR, (1, 2), 2).unwrap();
    let (displaced, hdisp) = n.child(to, b"target", DIR, (1, 3), 2).unwrap();
    let (from, hfrom) = n.child(displaced, b"from", DIR, (1, 4), 2).unwrap();
    let (id, hid) = n.child(from, b"item", REG, (1, 5), 1).unwrap();
    assert!(!lru_ids(&n).contains(&to));
    assert_invariants(&n);

    // Forgetting `displaced` also forgets `from` and `id`, returning `to` to `leaf_lru`.
    // `moved_child` must bail cleanly instead of re-linking `to`.
    n.moved_child(from, b"item", to, b"target", REG, (1, 5));
    assert_eq!(n.resolve(&hdisp), Err(HandleError::Stale));
    assert_eq!(n.resolve(&hfrom), Err(HandleError::Stale));
    assert_eq!(n.resolve(&hid), Err(HandleError::Stale));
    assert_eq!(n.resolve(&hto), Ok(to));
    assert_ne!(id, 0);
    assert!(lru_ids(&n).contains(&to));
    assert!(!n.children_of.contains_key(&to));
    assert_invariants(&n);
}

#[test]
fn large_subtree_forget_and_cross_anchor_move_scale_cleanly() {
    let mut n = Nodes::new(1);
    let (a1, _) = n.anchor(vol("v1"), dummy_target(), (1, 1), DIR);
    let (a2, _) = n.anchor(vol("v2"), dummy_target(), (2, 1), DIR);

    let mut next_ino = 10u64;
    let mut alloc_ino = || {
        let ino = next_ino;
        next_ino += 1;
        (1, ino)
    };

    // 4,000 direct siblings under `a1`.
    for i in 0..4_000u32 {
        let name = format!("sib-{i}");
        n.child(a1, name.as_bytes(), REG, alloc_ino(), 1).unwrap();
    }

    // 1,000-node subtree to forget (50 dirs x 19 files + 50 dirs = 1,000, nested under root_forget).
    let (root_forget, h_root_forget) = n.child(a1, b"forget_root", DIR, alloc_ino(), 2).unwrap();
    let mut forget_leaf_handles = Vec::with_capacity(950);
    let mut cur_dir = root_forget;
    for d in 0..50u32 {
        let dname = format!("fd-{d}");
        let (sub, _) = n
            .child(cur_dir, dname.as_bytes(), DIR, alloc_ino(), 2)
            .unwrap();
        for f in 0..19u32 {
            let fname = format!("ff-{f}");
            let (_, hf) = n.child(sub, fname.as_bytes(), REG, alloc_ino(), 1).unwrap();
            forget_leaf_handles.push(hf);
        }
        cur_dir = sub;
    }

    // 1,000-node subtree to move across anchors (50 nested dirs x 19 files + 50 dirs + root_move).
    let (root_move, h_root_move) = n.child(a1, b"move_root", DIR, alloc_ino(), 2).unwrap();
    let mut deep_leaf = 0;
    let mut cur_move_dir = root_move;
    for d in 0..50u32 {
        let dname = format!("md-{d}");
        let (sub, _) = n
            .child(cur_move_dir, dname.as_bytes(), DIR, alloc_ino(), 2)
            .unwrap();
        for f in 0..19u32 {
            let fname = format!("mf-{f}");
            let (fid, _) = n.child(sub, fname.as_bytes(), REG, alloc_ino(), 1).unwrap();
            deep_leaf = fid;
        }
        cur_move_dir = sub;
    }

    assert!(n.len() > 6_000);
    assert_invariants(&n);

    // Forget the 1,000+ node subtree.
    n.forget(root_forget);
    assert_eq!(n.resolve(&h_root_forget), Err(HandleError::Stale));
    for hf in &forget_leaf_handles {
        assert_eq!(n.resolve(hf), Err(HandleError::Stale));
    }
    assert_invariants(&n);

    // Cross-anchor move the 1,000+ node subtree to `a2`.
    let move_ident = n.ident(root_move).unwrap();
    n.moved_child(a1, b"move_root", a2, b"moved_root", DIR, move_ident);
    assert_eq!(n.resolve(&h_root_move), Ok(root_move));
    let deep_path = n.path(deep_leaf).unwrap();
    assert_eq!(deep_path.anchor, a2);
    assert_eq!(deep_path.names.first().unwrap(), b"moved_root");
    assert_eq!(deep_path.names.len(), 52);
    assert_invariants(&n);

    // Retire `a1` and verify `a2` + moved subtree remain intact.
    n.retire_anchor_id(a1);
    assert_eq!(n.resolve(&h_root_move), Ok(root_move));
    assert_eq!(n.path(deep_leaf).unwrap().anchor, a2);
    assert_invariants(&n);

    // Retire `a2` and verify total cleanup.
    n.retire_anchor_id(a2);
    assert!(n.is_empty());
    assert!(n.children_of.is_empty());
    assert_invariants(&n);
}
