use js_sys::{Array, BigUint64Array, Uint32Array, Uint8Array};
use peerbit_indexer_core::storage::ByteStorage;
use peerbit_shared_log_rust::EntryCoordinateCommit;
use wasm_bindgen::prelude::*;

use crate::coordinates::{
    coordinate_core_value_to_row, decode_coordinate_value, CoordinateCoreValue,
};
use crate::error::BackboneError;
use crate::js_interop::{
    array_from_value, ensure_same_len, parse_u64_string, string_batches_from_array,
    strings_from_array, strings_to_array, usize_values_from_array,
};
use crate::NativePeerbitBackbone;

pub(crate) fn leader_samples_to_rows(values: &[peerbit_shared_log_rust::LeaderSample]) -> Array {
    let out = Array::new();
    for value in values {
        let row = Array::new();
        row.push(&JsValue::from_str(&value.hash));
        row.push(&JsValue::from_bool(value.intersecting));
        out.push(&row);
    }
    out
}

pub(crate) fn leader_samples_to_optional_rows(
    values: &Option<Vec<peerbit_shared_log_rust::LeaderSample>>,
) -> JsValue {
    let Some(values) = values else {
        return JsValue::UNDEFINED;
    };
    leader_samples_to_rows(values).into()
}

pub(crate) fn clamp_replicas_u32(value: u32, lower: u32, higher: u32) -> u32 {
    value.min(higher).max(lower)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn coordinate_commits_from_string_columns(
    hashes: Array,
    gids: Array,
    hash_numbers: Array,
    coordinate_batches: Array,
    next_hash_batches: Array,
    assigned_to_range_boundaries: Uint8Array,
    requested_replicas: Array,
) -> Result<Vec<EntryCoordinateCommit>, BackboneError> {
    let hashes = strings_from_array(hashes)?;
    let gids = strings_from_array(gids)?;
    let hash_numbers = strings_from_array(hash_numbers)?;
    let coordinate_batches = coordinate_batches_from_array(coordinate_batches)?;
    let next_hash_batches =
        string_batches_from_array(next_hash_batches, "coordinate commit next hashes")?;
    let requested_replicas = usize_values_from_array(requested_replicas)?;
    coordinate_commits_from_parts(
        hashes,
        gids,
        hash_numbers
            .iter()
            .map(|value| parse_u64_string(value, "coordinate hash number"))
            .collect::<Result<Vec<_>, _>>()?,
        coordinate_batches,
        next_hash_batches,
        assigned_to_range_boundaries,
        requested_replicas,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn coordinate_commits_from_u64_columns(
    hashes: Array,
    gids: Array,
    hash_numbers: BigUint64Array,
    coordinate_counts: Uint32Array,
    coordinates: BigUint64Array,
    next_hash_batches: Array,
    assigned_to_range_boundaries: Uint8Array,
    requested_replicas: Uint32Array,
) -> Result<Vec<EntryCoordinateCommit>, BackboneError> {
    let hashes = strings_from_array(hashes)?;
    let gids = strings_from_array(gids)?;
    let hash_numbers = hash_numbers.to_vec();
    let coordinate_counts = coordinate_counts.to_vec();
    let coordinates = coordinates.to_vec();
    let next_hash_batches =
        string_batches_from_array(next_hash_batches, "coordinate commit next hashes")?;
    let requested_replicas = requested_replicas
        .to_vec()
        .into_iter()
        .map(|value| value as usize)
        .collect::<Vec<_>>();
    ensure_same_len(
        hashes.len(),
        coordinate_counts.len(),
        "coordinate commit coordinate counts",
    )?;
    let coordinate_total = coordinate_counts
        .iter()
        .try_fold(0usize, |sum, count| sum.checked_add(*count as usize))
        .ok_or(BackboneError::CoordinateCountOverflow)?;
    ensure_same_len(
        coordinate_total,
        coordinates.len(),
        "coordinate commit flattened coordinates",
    )?;
    let mut coordinate_batches = Vec::with_capacity(coordinate_counts.len());
    let mut offset = 0usize;
    for count in coordinate_counts {
        let end = offset + count as usize;
        coordinate_batches.push(coordinates[offset..end].to_vec());
        offset = end;
    }
    coordinate_commits_from_parts(
        hashes,
        gids,
        hash_numbers,
        coordinate_batches,
        next_hash_batches,
        assigned_to_range_boundaries,
        requested_replicas,
    )
}

#[allow(clippy::too_many_arguments)]
fn coordinate_commits_from_parts(
    hashes: Vec<String>,
    gids: Vec<String>,
    hash_numbers: Vec<u64>,
    coordinate_batches: Vec<Vec<u64>>,
    next_hash_batches: Vec<Vec<String>>,
    assigned_to_range_boundaries: Uint8Array,
    requested_replicas: Vec<usize>,
) -> Result<Vec<EntryCoordinateCommit>, BackboneError> {
    ensure_same_len(hashes.len(), gids.len(), "coordinate commit gid")?;
    ensure_same_len(
        hashes.len(),
        hash_numbers.len(),
        "coordinate commit hash number",
    )?;
    ensure_same_len(
        hashes.len(),
        coordinate_batches.len(),
        "coordinate commit coordinates",
    )?;
    ensure_same_len(
        hashes.len(),
        next_hash_batches.len(),
        "coordinate commit next hashes",
    )?;
    ensure_same_len(
        hashes.len(),
        assigned_to_range_boundaries.length() as usize,
        "coordinate commit assigned flags",
    )?;
    ensure_same_len(
        hashes.len(),
        requested_replicas.len(),
        "coordinate commit replicas",
    )?;

    let mut commits = Vec::with_capacity(hashes.len());
    for (index, ((((hash, gid), coordinates), next_hashes), requested_replicas)) in hashes
        .into_iter()
        .zip(gids)
        .zip(coordinate_batches)
        .zip(next_hash_batches)
        .zip(requested_replicas)
        .enumerate()
    {
        commits.push(EntryCoordinateCommit {
            hash,
            gid,
            hash_number: hash_numbers[index],
            coordinates,
            next_hashes,
            assigned_to_range_boundary: assigned_to_range_boundaries.get_index(index as u32) != 0,
            requested_replicas,
        });
    }
    Ok(commits)
}

fn coordinate_batches_from_array(values: Array) -> Result<Vec<Vec<u64>>, BackboneError> {
    let mut out = Vec::with_capacity(values.length() as usize);
    for index in 0..values.length() {
        let value = values.get(index);
        if !Array::is_array(&value) {
            return Err(BackboneError::ExpectedArray("coordinate batch"));
        }
        out.push(coordinate_numbers_from_array(Array::from(&value))?);
    }
    Ok(out)
}

pub(crate) fn coordinate_numbers_from_array(values: Array) -> Result<Vec<u64>, BackboneError> {
    let mut out = Vec::with_capacity(values.length() as usize);
    for index in 0..values.length() {
        let value = values.get(index);
        if let Some(value) = value.as_string() {
            out.push(parse_u64_string(&value, "coordinate")?);
        } else if let Some(value) = value.as_f64() {
            out.push(
                crate::js_interop::checked_u64_from_f64(value)
                    .ok_or(BackboneError::Expected("coordinate string array"))?,
            );
        } else {
            return Err(BackboneError::Expected("coordinate string array"));
        }
    }
    Ok(out)
}

#[wasm_bindgen]
impl NativePeerbitBackbone {
    pub fn entry_coordinate_hashes(&self) -> Array {
        self.shared_log.entry_coordinate_hashes()
    }

    pub fn get_entry_coordinates(&self, hash: &str) -> JsValue {
        self.shared_log.get_entry_coordinates(hash)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn find_leaders(
        &self,
        cursors: Array,
        replicas: usize,
        role_age_ms: f64,
        now: String,
        peer_filter: JsValue,
        expand_peer_filter: bool,
        self_hash: String,
        include_self: bool,
        full_replica_fallback: bool,
        include_strict_full_replica: bool,
    ) -> Result<Array, JsValue> {
        self.shared_log.find_leaders(
            cursors,
            replicas,
            role_age_ms,
            now,
            peer_filter,
            expand_peer_filter,
            self_hash,
            include_self,
            full_replica_fallback,
            include_strict_full_replica,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn find_leaders_batch(
        &self,
        cursor_batches: Array,
        replica_counts: Array,
        role_age_ms: f64,
        now: String,
        peer_filter: JsValue,
        expand_peer_filter: bool,
        self_hash: String,
        include_self: bool,
        full_replica_fallback: bool,
        include_strict_full_replica: bool,
    ) -> Result<Array, JsValue> {
        self.shared_log.find_leaders_batch(
            cursor_batches,
            replica_counts,
            role_age_ms,
            now,
            peer_filter,
            expand_peer_filter,
            self_hash,
            include_self,
            full_replica_fallback,
            include_strict_full_replica,
        )
    }

    pub fn get_grid(&self, from: String, count: usize) -> Result<Array, JsValue> {
        self.shared_log.get_grid(from, count)
    }

    pub fn get_gid_coordinates(&self, gid: String, count: usize) -> Array {
        self.shared_log.get_gid_coordinates(gid, count)
    }

    pub fn entry_hashes_for_hash_numbers(&self, hash_numbers: Array) -> Result<Array, JsValue> {
        self.shared_log.entry_hashes_for_hash_numbers(hash_numbers)
    }

    pub fn entry_hashes_for_hash_numbers_u64(
        &self,
        hash_numbers: BigUint64Array,
    ) -> Result<Array, JsValue> {
        self.shared_log
            .entry_hashes_for_hash_numbers_u64(hash_numbers)
    }

    pub fn entry_hashes_for_hash_numbers_flat_u64(&self, hash_numbers: BigUint64Array) -> Array {
        self.shared_log
            .entry_hashes_for_hash_numbers_flat_u64(hash_numbers)
    }

    pub fn entry_hash_numbers_in_range(
        &self,
        start1: String,
        end1: String,
        start2: String,
        end2: String,
    ) -> Result<Array, JsValue> {
        self.shared_log
            .entry_hash_numbers_in_range(start1, end1, start2, end2)
    }

    pub fn entry_hash_numbers_in_range_u64(
        &self,
        start1: String,
        end1: String,
        start2: String,
        end2: String,
    ) -> Result<BigUint64Array, JsValue> {
        self.shared_log
            .entry_hash_numbers_in_range_u64(start1, end1, start2, end2)
    }

    pub fn entry_hash_numbers_in_range_limited(
        &self,
        start1: String,
        end1: String,
        start2: String,
        end2: String,
        limit: u32,
    ) -> Result<Array, JsValue> {
        self.shared_log
            .entry_hash_numbers_in_range_limited(start1, end1, start2, end2, limit)
    }

    pub fn entry_hash_numbers_in_range_u64_limited(
        &self,
        start1: String,
        end1: String,
        start2: String,
        end2: String,
        limit: u32,
    ) -> Result<BigUint64Array, JsValue> {
        self.shared_log
            .entry_hash_numbers_in_range_u64_limited(start1, end1, start2, end2, limit)
    }

    pub fn count_entry_coordinates_in_ranges(
        &self,
        start1: Array,
        end1: Array,
        start2: Array,
        end2: Array,
        include_assigned_to_range_boundary: bool,
    ) -> Result<usize, JsValue> {
        self.shared_log.count_entry_coordinates_in_ranges(
            start1,
            end1,
            start2,
            end2,
            include_assigned_to_range_boundary,
        )
    }

    pub fn entry_coordinate_fields(&self) -> Result<Array, JsValue> {
        let out = Array::new();
        for (_, value) in self.coordinate_values.entries() {
            let coordinate = decode_coordinate_value(&value)?;
            out.push(&coordinate_core_value_to_row(&coordinate));
        }
        Ok(out)
    }

    pub fn clear_shared_log(&mut self) {
        self.shared_log.clear();
        self.clear_coordinate_core();
    }

    pub fn clear_entry_coordinates(&mut self) {
        self.shared_log.clear_entry_coordinates();
        self.clear_coordinate_core();
    }

    pub fn full_replica_candidates_for(
        &self,
        min_replicas: usize,
        self_hash: String,
        include_strict: bool,
    ) -> Array {
        self.shared_log
            .full_replica_candidates_for(min_replicas, self_hash, include_strict)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn get_routing_full_replica_leaders(
        &self,
        replicas: usize,
        role_age_ms: f64,
        now: String,
        peer_filter: JsValue,
        expand_peer_filter: bool,
        self_hash: String,
        include_self: bool,
        full_replica_fallback: bool,
        include_strict_full_replica: bool,
    ) -> Result<JsValue, JsValue> {
        let leaders = self
            .shared_log
            .plan_routing_full_replica_leaders_core(
                replicas,
                role_age_ms,
                &now,
                peer_filter,
                expand_peer_filter,
                &self_hash,
                include_self,
                full_replica_fallback,
                include_strict_full_replica,
            )
            .map_err(JsValue::from)?;
        Ok(leader_samples_to_optional_rows(&leaders))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn put_range(
        &mut self,
        id: String,
        hash: String,
        timestamp: String,
        start1: String,
        end1: String,
        start2: String,
        end2: String,
        width: String,
        mode: u8,
    ) -> Result<(), JsValue> {
        self.shared_log
            .put(id, hash, timestamp, start1, end1, start2, end2, width, mode)
    }

    pub fn delete_range(&mut self, id: &str) -> bool {
        self.shared_log.delete(id)
    }

    pub fn put_entry_coordinates(
        &mut self,
        hash: String,
        gid: String,
        hash_number: String,
        coordinates: Array,
        assigned_to_range_boundary: bool,
        requested_replicas: usize,
    ) -> Result<(), JsValue> {
        let hash_for_core = hash.clone();
        let gid_for_core = gid.clone();
        let hash_number_for_core = hash_number.clone();
        let coordinates_for_core = coordinates.clone();
        self.shared_log.put_entry_coordinates(
            hash,
            gid,
            hash_number,
            coordinates,
            assigned_to_range_boundary,
            requested_replicas,
        )?;
        self.put_coordinate_core_from_parts(
            hash_for_core,
            gid_for_core,
            &hash_number_for_core,
            coordinates_for_core,
            assigned_to_range_boundary,
            requested_replicas,
            0,
            Vec::new(),
        )?;
        Ok(())
    }

    pub fn delete_entry_coordinates(&mut self, hash: &str) -> bool {
        let deleted_shared_log = self.shared_log.delete_entry_coordinates(hash);
        let deleted_core = self.delete_coordinate_core(hash);
        deleted_shared_log || deleted_core
    }

    pub fn delete_entry_coordinates_batch(&mut self, hashes: Array) -> Result<(), JsValue> {
        let hashes_for_core = hashes.clone();
        self.shared_log.delete_entry_coordinates_batch(hashes)?;
        self.delete_coordinate_core_batch(hashes_for_core)?;
        Ok(())
    }

    pub fn commit_entry_coordinates(
        &mut self,
        hash: String,
        gid: String,
        hash_number: String,
        coordinates: Array,
        next_hashes: Array,
        assigned_to_range_boundary: bool,
        requested_replicas: usize,
    ) -> Result<(), JsValue> {
        let hash_for_core = hash.clone();
        let gid_for_core = gid.clone();
        let hash_number_for_core = hash_number.clone();
        let coordinates_for_core = coordinates.clone();
        let next_hashes_for_core = next_hashes.clone();
        self.shared_log.commit_entry_coordinates(
            hash,
            gid,
            hash_number,
            coordinates,
            next_hashes,
            assigned_to_range_boundary,
            requested_replicas,
        )?;
        self.put_coordinate_core_from_parts(
            hash_for_core,
            gid_for_core,
            &hash_number_for_core,
            coordinates_for_core,
            assigned_to_range_boundary,
            requested_replicas,
            0,
            Vec::new(),
        )?;
        self.delete_coordinate_core_batch(next_hashes_for_core)?;
        Ok(())
    }

    pub fn commit_entry_coordinates_batch(
        &mut self,
        hashes: Array,
        gids: Array,
        hash_numbers: Array,
        coordinate_batches: Array,
        next_hash_batches: Array,
        assigned_to_range_boundaries: Uint8Array,
        requested_replicas: Array,
    ) -> Result<(), JsValue> {
        let commits = coordinate_commits_from_string_columns(
            hashes,
            gids,
            hash_numbers,
            coordinate_batches,
            next_hash_batches,
            assigned_to_range_boundaries,
            requested_replicas,
        )?;
        self.commit_entry_coordinate_commits(commits);
        Ok(())
    }

    pub fn commit_entry_coordinates_batch_u64(
        &mut self,
        hashes: Array,
        gids: Array,
        hash_numbers: BigUint64Array,
        coordinate_counts: Uint32Array,
        coordinates: BigUint64Array,
        next_hash_batches: Array,
        assigned_to_range_boundaries: Uint8Array,
        requested_replicas: Uint32Array,
    ) -> Result<(), JsValue> {
        let commits = coordinate_commits_from_u64_columns(
            hashes,
            gids,
            hash_numbers,
            coordinate_counts,
            coordinates,
            next_hash_batches,
            assigned_to_range_boundaries,
            requested_replicas,
        )?;
        self.commit_entry_coordinate_commits(commits);
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn plan_entry_leaders_for_gid(
        &self,
        gid: String,
        replicas: usize,
        role_age_ms: f64,
        now: String,
        peer_filter: JsValue,
        expand_peer_filter: bool,
        self_hash: String,
        include_self: bool,
        full_replica_fallback: bool,
        include_strict_full_replica: bool,
    ) -> Result<Array, JsValue> {
        self.shared_log.plan_entry_leaders_for_gid(
            gid,
            replicas,
            role_age_ms,
            now,
            peer_filter,
            expand_peer_filter,
            self_hash,
            include_self,
            full_replica_fallback,
            include_strict_full_replica,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn plan_leaders_for_gids_batch(
        &self,
        gids: Array,
        replica_counts: Array,
        role_age_ms: f64,
        now: String,
        peer_filter: JsValue,
        expand_peer_filter: bool,
        self_hash: String,
        include_self: bool,
        full_replica_fallback: bool,
        include_strict_full_replica: bool,
    ) -> Result<Array, JsValue> {
        self.shared_log.plan_leaders_for_gids_batch(
            gids,
            replica_counts,
            role_age_ms,
            now,
            peer_filter,
            expand_peer_filter,
            self_hash,
            include_self,
            full_replica_fallback,
            include_strict_full_replica,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn plan_leader_samples_for_gids_batch(
        &self,
        gids: Array,
        replica_counts: Array,
        role_age_ms: f64,
        now: String,
        peer_filter: JsValue,
        expand_peer_filter: bool,
        self_hash: String,
        include_self: bool,
        full_replica_fallback: bool,
        include_strict_full_replica: bool,
    ) -> Result<Array, JsValue> {
        self.shared_log.plan_leader_samples_for_gids_batch(
            gids,
            replica_counts,
            role_age_ms,
            now,
            peer_filter,
            expand_peer_filter,
            self_hash,
            include_self,
            full_replica_fallback,
            include_strict_full_replica,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn plan_request_prune_all_confirmed(
        &mut self,
        hashes: Array,
        role_age_ms: f64,
        now: String,
        peer_filter: JsValue,
        expand_peer_filter: bool,
        self_hash: String,
        include_self: bool,
        full_replica_fallback: bool,
        include_strict_full_replica: bool,
    ) -> Result<JsValue, JsValue> {
        let hashes = strings_from_array(hashes)?;
        let gids = self.plan_request_prune_all_confirmed_core(
            hashes,
            role_age_ms,
            &now,
            peer_filter,
            expand_peer_filter,
            &self_hash,
            include_self,
            full_replica_fallback,
            include_strict_full_replica,
        )?;
        Ok(match gids {
            Some(gids) => strings_to_array(gids).into(),
            None => JsValue::UNDEFINED,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn plan_request_prune_all_confirmed_no_gid_return(
        &mut self,
        hashes: Array,
        role_age_ms: f64,
        now: String,
        peer_filter: JsValue,
        expand_peer_filter: bool,
        self_hash: String,
        include_self: bool,
        full_replica_fallback: bool,
        include_strict_full_replica: bool,
    ) -> Result<bool, JsValue> {
        let hashes = strings_from_array(hashes)?;
        if let Some(all_confirmed) = self.try_plan_request_prune_full_replica_confirm(
            &hashes,
            role_age_ms,
            &now,
            peer_filter.clone(),
            expand_peer_filter,
            &self_hash,
            include_self,
            full_replica_fallback,
            include_strict_full_replica,
        )? {
            return Ok(all_confirmed);
        }
        Ok(self
            .plan_request_prune_all_confirmed_core(
                hashes,
                role_age_ms,
                &now,
                peer_filter,
                expand_peer_filter,
                &self_hash,
                include_self,
                full_replica_fallback,
                include_strict_full_replica,
            )?
            .is_some())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn plan_entry_assignment_for_gid(
        &self,
        gid: String,
        replicas: usize,
        role_age_ms: f64,
        now: String,
        peer_filter: JsValue,
        expand_peer_filter: bool,
        self_hash: String,
        include_self: bool,
        full_replica_fallback: bool,
        include_strict_full_replica: bool,
    ) -> Result<Array, JsValue> {
        self.shared_log.plan_entry_assignment_for_gid(
            gid,
            replicas,
            role_age_ms,
            now,
            peer_filter,
            expand_peer_filter,
            self_hash,
            include_self,
            full_replica_fallback,
            include_strict_full_replica,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn plan_local_append_for_gid_compact(
        &mut self,
        entry_hash: String,
        gid: String,
        entry_hash_number: String,
        next_hashes: Array,
        replicas: usize,
        role_age_ms: f64,
        now: String,
        peer_filter: JsValue,
        expand_peer_filter: bool,
        self_hash: String,
        include_self: bool,
        full_replica_fallback: bool,
        include_strict_full_replica: bool,
    ) -> Result<Array, JsValue> {
        let next_hashes_for_core = next_hashes.clone();
        let row = self.shared_log.plan_local_append_for_gid_compact(
            entry_hash,
            gid,
            entry_hash_number,
            next_hashes,
            replicas,
            role_age_ms,
            now,
            peer_filter,
            expand_peer_filter,
            self_hash,
            include_self,
            full_replica_fallback,
            include_strict_full_replica,
        )?;
        self.commit_coordinate_core_from_compact_row(
            row.get(3),
            next_hashes_for_core,
            Array::new(),
            0,
            Vec::new(),
        )?;
        Ok(row)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn commit_local_append_for_gid_compact(
        &mut self,
        entry_hash: String,
        gid: String,
        entry_hash_number: String,
        next_hashes: Array,
        delete_hashes: Array,
        replicas: usize,
        role_age_ms: f64,
        now: String,
        peer_filter: JsValue,
        expand_peer_filter: bool,
        self_hash: String,
        include_self: bool,
        full_replica_fallback: bool,
        include_strict_full_replica: bool,
    ) -> Result<Array, JsValue> {
        let next_hashes_for_core = next_hashes.clone();
        let delete_hashes_for_core = delete_hashes.clone();
        let row = self.shared_log.commit_local_append_for_gid_compact(
            entry_hash,
            gid,
            entry_hash_number,
            next_hashes,
            delete_hashes,
            replicas,
            role_age_ms,
            now,
            peer_filter,
            expand_peer_filter,
            self_hash,
            include_self,
            full_replica_fallback,
            include_strict_full_replica,
        )?;
        self.commit_coordinate_core_from_compact_row(
            row.get(3),
            next_hashes_for_core,
            delete_hashes_for_core,
            0,
            Vec::new(),
        )?;
        Ok(row)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn plan_append_for_gid(
        &mut self,
        entry_hash: String,
        gid: String,
        entry_hash_number: String,
        next_hashes: Array,
        replicas: usize,
        full_replica_candidates: Array,
        fallback_recipients: Array,
        delivery_self_hash: String,
        delivery_enabled: bool,
        reliability_ack: bool,
        min_acks: JsValue,
        require_recipients: bool,
        role_age_ms: f64,
        now: String,
        peer_filter: JsValue,
        expand_peer_filter: bool,
        self_hash: String,
        include_self: bool,
        full_replica_fallback: bool,
        include_strict_full_replica: bool,
    ) -> Result<Array, JsValue> {
        let next_hashes_for_core = next_hashes.clone();
        let row = self.shared_log.plan_append_for_gid(
            entry_hash,
            gid,
            entry_hash_number,
            next_hashes,
            replicas,
            full_replica_candidates,
            fallback_recipients,
            delivery_self_hash,
            delivery_enabled,
            reliability_ack,
            min_acks,
            require_recipients,
            role_age_ms,
            now,
            peer_filter,
            expand_peer_filter,
            self_hash,
            include_self,
            full_replica_fallback,
            include_strict_full_replica,
        )?;
        self.commit_coordinate_core_from_compact_row(
            row.get(5),
            next_hashes_for_core,
            Array::new(),
            0,
            Vec::new(),
        )?;
        Ok(row)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn plan_append_for_gids_batch(
        &mut self,
        entry_hashes: Array,
        gids: Array,
        entry_hash_numbers: Array,
        next_hash_batches: Array,
        replica_counts: Array,
        full_replica_candidates: Array,
        fallback_recipients: Array,
        delivery_self_hash: String,
        delivery_enabled: bool,
        reliability_ack: bool,
        min_acks: JsValue,
        require_recipients: bool,
        role_age_ms: f64,
        now: String,
        peer_filter: JsValue,
        expand_peer_filter: bool,
        self_hash: String,
        include_self: bool,
        full_replica_fallback: bool,
        include_strict_full_replica: bool,
    ) -> Result<Array, JsValue> {
        let next_hash_batches_for_core = next_hash_batches.clone();
        let rows = self.shared_log.plan_append_for_gids_batch(
            entry_hashes,
            gids,
            entry_hash_numbers,
            next_hash_batches,
            replica_counts,
            full_replica_candidates,
            fallback_recipients,
            delivery_self_hash,
            delivery_enabled,
            reliability_ack,
            min_acks,
            require_recipients,
            role_age_ms,
            now,
            peer_filter,
            expand_peer_filter,
            self_hash,
            include_self,
            full_replica_fallback,
            include_strict_full_replica,
        )?;
        for index in 0..rows.length() {
            let row = array_from_value(rows.get(index), "append batch plan row")?;
            let next_hashes = array_from_value(
                next_hash_batches_for_core.get(index),
                "append batch next hashes",
            )?;
            self.commit_coordinate_core_from_compact_row(
                row.get(5),
                next_hashes,
                Array::new(),
                0,
                Vec::new(),
            )?;
        }
        Ok(rows)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn plan_receive_coordinates_for_gids_batch(
        &mut self,
        entry_hashes: Array,
        gids: Array,
        entry_hash_numbers: Array,
        next_hash_batches: Array,
        replica_counts: Array,
        role_age_ms: f64,
        now: String,
        peer_filter: JsValue,
        expand_peer_filter: bool,
        self_hash: String,
        include_self: bool,
        full_replica_fallback: bool,
        include_strict_full_replica: bool,
    ) -> Result<Array, JsValue> {
        let next_hash_batches_for_core = next_hash_batches.clone();
        let rows = self.shared_log.plan_receive_coordinates_for_gids_batch(
            entry_hashes,
            gids,
            entry_hash_numbers,
            next_hash_batches,
            replica_counts,
            role_age_ms,
            now,
            peer_filter,
            expand_peer_filter,
            self_hash,
            include_self,
            full_replica_fallback,
            include_strict_full_replica,
        )?;
        for index in 0..rows.length() {
            let row = array_from_value(rows.get(index), "receive coordinate batch plan row")?;
            let next_hashes = array_from_value(
                next_hash_batches_for_core.get(index),
                "receive coordinate batch next hashes",
            )?;
            self.commit_coordinate_core_from_compact_row(
                row.get(4),
                next_hashes,
                Array::new(),
                0,
                Vec::new(),
            )?;
        }
        Ok(rows)
    }
}

impl NativePeerbitBackbone {
    pub(crate) fn commit_entry_coordinate_commits(&mut self, commits: Vec<EntryCoordinateCommit>) {
        if !commits.is_empty() {
            self.coordinate_index.reserve(commits.len());
            self.coordinate_values.reserve(commits.len());
        }
        for commit in &commits {
            self.put_coordinate_core(
                commit.hash.clone(),
                &commit.gid,
                commit.hash_number,
                &commit.coordinates,
                commit.assigned_to_range_boundary,
                commit.requested_replicas,
                0,
                Vec::new(),
                true,
            );
            self.delete_coordinate_core_strings(&commit.next_hashes);
        }
        self.shared_log.commit_entry_coordinates_batch_core(commits);
    }

    #[allow(clippy::too_many_arguments)]
    fn try_plan_request_prune_full_replica_confirm(
        &self,
        hashes: &[String],
        role_age_ms: f64,
        now: &str,
        peer_filter: JsValue,
        expand_peer_filter: bool,
        self_hash: &str,
        include_self: bool,
        full_replica_fallback: bool,
        include_strict_full_replica: bool,
    ) -> Result<Option<bool>, BackboneError> {
        if hashes.is_empty() {
            return Ok(Some(false));
        }
        let mut common_replicas = None;
        for hash in hashes {
            if !self.blocks.has(hash) {
                return Ok(Some(false));
            }
            let Some((_, replicas)) = self.log.entry_prune_confirm_metadata_ref(hash) else {
                return Ok(Some(false));
            };
            let Some(requested_replicas) = replicas
                .map(|replicas| replicas as usize)
                .or_else(|| self.shared_log.entry_requested_replicas(hash))
            else {
                return Ok(Some(false));
            };
            match common_replicas {
                Some(common_replicas) if common_replicas != requested_replicas => {
                    return Ok(None);
                }
                Some(_) => {}
                None => common_replicas = Some(requested_replicas),
            }
        }

        let Some(common_replicas) = common_replicas else {
            return Ok(Some(false));
        };
        Ok(self.shared_log.full_replica_self_leader_for_replicas(
            common_replicas,
            role_age_ms,
            now,
            peer_filter,
            expand_peer_filter,
            self_hash,
            include_self,
            full_replica_fallback,
            include_strict_full_replica,
        )?)
    }

    #[allow(clippy::too_many_arguments)]
    fn plan_request_prune_all_confirmed_core(
        &mut self,
        hashes: Vec<String>,
        role_age_ms: f64,
        now: &str,
        peer_filter: JsValue,
        expand_peer_filter: bool,
        self_hash: &str,
        include_self: bool,
        full_replica_fallback: bool,
        include_strict_full_replica: bool,
    ) -> Result<Option<Vec<String>>, BackboneError> {
        let empty = || Ok(None);
        if hashes.is_empty() {
            return empty();
        }

        let mut candidate_gids = Vec::with_capacity(hashes.len());
        let mut candidate_replicas = Vec::with_capacity(hashes.len());

        for hash in hashes.iter() {
            if !self.blocks.has(hash) {
                return empty();
            }

            let Some((gid, replicas)) = self.log.entry_prune_confirm_metadata_ref(hash) else {
                return empty();
            };
            let Some(requested_replicas) = replicas
                .map(|replicas| replicas as usize)
                .or_else(|| self.shared_log.entry_requested_replicas(hash))
            else {
                return empty();
            };

            candidate_gids.push(gid.to_string());
            candidate_replicas.push(requested_replicas);
        }

        let all_local_leaders = self.shared_log.all_local_leaders_for_gids_batch(
            &candidate_gids,
            &candidate_replicas,
            role_age_ms,
            now,
            peer_filter,
            expand_peer_filter,
            self_hash,
            include_self,
            full_replica_fallback,
            include_strict_full_replica,
        )?;
        if !all_local_leaders {
            return empty();
        }

        Ok(Some(candidate_gids))
    }

    pub(crate) fn put_decoded_coordinate_core(
        &mut self,
        coordinate: CoordinateCoreValue,
        record_journal: bool,
    ) -> Result<(), BackboneError> {
        self.shared_log.put_entry_coordinates_core(
            coordinate.hash.clone(),
            coordinate.gid.clone(),
            coordinate.hash_number,
            coordinate.coordinates.clone(),
            coordinate.assigned_to_range_boundary,
            coordinate.requested_replicas,
        );
        self.put_coordinate_core(
            coordinate.hash,
            &coordinate.gid,
            coordinate.hash_number,
            &coordinate.coordinates,
            coordinate.assigned_to_range_boundary,
            coordinate.requested_replicas,
            coordinate.wall_time,
            coordinate.meta_bytes,
            record_journal,
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::error::BackboneError;

    #[test]
    fn coordinate_array_error_message_matches_historical_string() {
        // `coordinate_numbers_from_array` needs a live JS engine, but its
        // error variant must keep rendering the exact string previously
        // built with `JsValue::from_str`.
        assert_eq!(
            BackboneError::Expected("coordinate string array").to_string(),
            "Expected coordinate string array"
        );
    }

    #[test]
    fn plan_error_messages_match_historical_strings() {
        assert_eq!(
            BackboneError::CoordinateCountOverflow.to_string(),
            "Coordinate count overflow"
        );
        assert_eq!(
            BackboneError::ExpectedArray("coordinate batch").to_string(),
            "Expected coordinate batch array"
        );
    }

    #[test]
    fn shared_log_errors_render_through_the_bridge_unchanged() {
        let inner = peerbit_shared_log_rust::SharedLogError::MissingCompactAppendFacts;
        let expected = inner.to_string();
        assert_eq!(BackboneError::SharedLog(inner).to_string(), expected);
    }
}
