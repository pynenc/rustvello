//! The rules that the store keeps, and the tests that fail when one is broken.
//!
//! What no test shows is said with the rule.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

struct Rule {
    says: &'static str,
    /// The strongest first.
    tests: &'static [&'static str],
    /// What no test in these crates shows.
    open: &'static str,
}

/// In the order of the design, from 1.
const RULES: [Rule; 27] = [
    Rule {
        says: "One referee record, which changes only if nobody changed it since it was read",
        tests: &[
            "of_many_keepers_that_write_a_file_at_once_one_wins",
            "a_record_in_memory_changes_only_if_nobody_changed_it",
            "a_record_in_a_file_changes_only_if_nobody_changed_it",
            "one_of_many_writers_wins_each_round",
            "the_record_changes_only_if_nobody_changed_it_since_it_was_read",
            "an_unclear_change_of_the_record_can_be_read_back",
            "a_write_without_an_answer_is_unclear_and_can_be_read_back",
            "a_writer_that_comes_back_with_its_folder_is_followed_at_once",
            "a_writer_that_finds_another_one_in_its_epoch_steps_down",
        ],
        open: "Kubernetes is played by a small server in the tests, not a real cluster.",
    },
    Rule {
        says: "Accepted means that every place on the list has synced the frame",
        tests: &[
            "it_is_noticed_when_a_place_confirms_before_its_sync",
            "it_is_noticed_when_a_confirmation_counts_by_address",
            "a_place_refuses_an_older_writer_also_after_a_restart",
            "a_newer_epoch_is_on_the_disk_before_anything_is_answered_to_it",
            "a_late_request_to_set_a_frame_aside_cuts_nothing_else",
        ],
        open: "",
    },
    Rule {
        says: "At a change of writer the new writer's log is the truth, whole",
        tests: &[
            "it_is_noticed_when_a_new_writer_serves_before_all_places_are_equal",
            "it_is_noticed_when_a_new_writer_shortens_the_list_at_once",
            "it_is_noticed_when_a_new_writer_cuts_the_end_of_its_log",
            "a_silent_writer_is_replaced_and_leaves_the_list_only_later",
            "a_writer_leaves_after_its_last_frame_and_the_next_one_takes_over_at_once",
            "with_a_bucket_its_log_up_to_the_marker_is_the_truth",
            "clients_see_nothing_of_a_writer_that_is_lost",
            "a_new_writer_leaves_the_role_to_a_place_whose_log_goes_on_longer",
            "a_writer_that_never_begins_to_serve_is_replaced_although_it_goes_on_asking",
        ],
        open: "",
    },
    Rule {
        says: "The list has a floor of two places; below it submits wait",
        tests: &[
            "it_is_noticed_when_submits_are_answered_below_the_floor",
            "below_the_floor_only_the_answers_to_submits_wait",
            "it_is_noticed_when_the_door_opens_before_the_list_write_is_known",
            "a_newcomer_is_listed_only_with_the_same_end_and_the_stated_hash",
            "while_the_answer_of_the_referee_is_unclear_a_newcomer_counts_like_a_listed_one",
            "with_one_copy_submits_wait_until_there_is_another",
        ],
        open: "That no two keepers share a machine is the business of the deployment.",
    },
    Rule {
        says: "A silent keeper is removed after a set time, by a referee write",
        tests: &[
            "a_silent_writer_is_replaced_and_leaves_the_list_only_later",
            "a_process_that_stood_still_takes_nobody_for_silent",
            "nothing_accepted_is_lost_and_the_store_serves_again_after_any_faults",
        ],
        open: "A keeper that answers, but too slowly.",
    },
    Rule {
        says: "The time limit sits between the places, on steady clocks",
        tests: &[
            "it_is_noticed_when_a_writer_answers_after_its_time_limit",
            "a_place_that_just_confirmed_follows_no_other_writer_until_the_limit_is_over",
            "without_a_time_limit_answers_may_be_old_but_nothing_is_lost",
            "a_promise_to_one_writer_does_not_end_because_another_one_started_again",
            "a_copy_answers_reads_when_asked_and_says_how_old_they_are",
        ],
        open: "",
    },
    Rule {
        says: "A start without a listed keeper is a recorded step of its own",
        tests: &[
            "it_is_noticed_when_a_keeper_off_the_list_takes_over",
            "a_keeper_off_the_list_takes_over_only_when_a_person_says_so_and_waits_the_limit",
            "a_new_keeper_starts_from_the_bucket_when_no_listed_one_does",
            "with_a_bucket_one_keeper_is_enough_and_a_new_machine_starts_from_it",
            "a_folder_with_a_log_never_begins_an_empty_store",
            "a_forced_writer_waits_until_the_old_one_has_looked_at_the_referee",
        ],
        open: "",
    },
    Rule {
        says: "One process per folder, and no network file system",
        tests: &[
            "one_process_per_folder_until_it_ends_or_crashes",
            "a_second_holder_of_the_lock_is_refused",
            "a_network_file_system_is_refused",
            "a_folder_has_one_process_and_one_store_within_it",
        ],
        open: "",
    },
    Rule {
        says: "The log is the truth, and a chain",
        tests: &[
            "starts_that_crash_too_lose_nothing",
            "a_frame_is_appended_only_onto_the_hash_it_names",
            "a_frame_of_another_store_is_refused",
            "the_hash_covers_every_field_of_the_head",
            "a_frame_on_another_chain_is_damage",
            "what_was_synced_survives_every_crash",
        ],
        open: "",
    },
    Rule {
        says: "Changes, not commands: only `apply` changes the state",
        tests: &[
            "a_replay_gives_the_live_state_with_and_without_a_snapshot",
            "a_copy_that_applies_the_frames_is_equal_and_knows_the_hash_before",
            "a_failed_call_leaves_nothing_behind",
            "a_read_cannot_change_anything",
        ],
        open: "",
    },
    Rule {
        says: "One door: an answer leaves only when what it could have seen is accepted",
        tests: &[
            "no_answer_shows_a_change_that_a_lost_frame_made",
            "no_answer_leaves_before_the_sync_of_the_frame_it_could_have_seen",
            "a_stop_at_any_call_of_the_disk_loses_nothing_that_was_answered",
            "it_is_noticed_when_a_writer_goes_on_after_an_unclear_answer",
            "no_step_of_a_run_is_lost_or_half_done",
            "a_block_of_submits_is_there_whole_or_not_at_all",
            "a_delayed_retry_is_queued_once_and_for_its_time",
            "a_sleep_of_a_workflow_ends_once_and_not_before_its_time",
            "a_saved_step_of_a_workflow_is_there",
            "a_signal_is_stored_and_wakes_its_wait_or_neither",
            "a_rate_limit_counts_every_start_and_loses_no_run",
            "a_trigger_fires_once",
            "a_join_starts_its_next_step_once",
            "a_store_in_a_folder_keeps_what_it_answered_when_its_process_is_killed",
        ],
        open: "",
    },
    Rule {
        says: "A copy applies a frame only when it knows that it is accepted",
        tests: &["it_is_noticed_when_a_start_replays_what_may_not_be_accepted"],
        open: "",
    },
    Rule {
        says: "The state hash is checked before a frame is confirmed",
        tests: &[
            "it_is_noticed_when_nobody_looks_at_the_state_hash",
            "a_wrong_state_hash_is_confirmed_by_nobody",
            "a_wrong_state_in_memory_never_gets_into_an_accepted_frame",
            "a_writer_with_a_wrong_hash_does_not_write_that_position_again",
            "a_state_hash_that_does_not_follow_from_the_rows_is_found_with_its_position",
            "all_rows_are_counted_again_every_night",
        ],
        open: "",
    },
    Rule {
        says: "Checked before written; a call that fails twice, or stops the store again and again, is \
               set aside",
        tests: &[
            "a_change_that_breaks_a_row_is_refused_with_all_of_its_call",
            "a_call_that_fails_twice_is_set_aside_and_leaves_nothing",
            "a_call_that_fails_twice_in_the_same_way_is_refused_until_it_is_released",
            "a_call_that_stops_the_process_runs_alone_three_times_and_is_then_refused",
            "a_call_that_stops_the_process_again_and_again_is_refused_for_a_while",
        ],
        open: "",
    },
    Rule {
        says: "An index holds nothing of its own",
        tests: &[
            "a_store_in_a_folder_answers_as_sqlite_after_power_cuts_too",
            "in_any_order_of_steps_no_run_is_lost_and_every_count_is_right",
            "a_store_in_memory_answers_as_sqlite",
            "a_run_in_a_file_answers_like_a_live_one",
        ],
        open: "",
    },
    Rule {
        says: "The engine reads no clock; time moves between frames by a capped step. The wall time is the middle of the clocks of the keepers, never goes back and never stands still",
        tests: &[
            "a_pause_of_any_length_moves_the_stores_time_by_one_capped_step",
            "a_pause_of_the_store_moves_its_time_by_one_small_step",
            "the_wall_time_never_goes_back",
            "a_store_that_is_ahead_of_the_clocks_goes_on_at_half_speed",
            "a_majority_of_the_clocks_sets_the_time_of_the_store",
            "a_copy_with_a_wrong_clock_goes_last_and_takes_over_when_no_other_one_does",
            "a_large_step_needs_the_other_clock_to_agree",
            "whether_a_worker_is_dead_is_decided_in_store_time",
            "a_keeper_with_a_wrong_clock_or_an_old_program_is_passed_over",
        ],
        open: "",
    },
    Rule {
        says: "A repeat gets the first answer",
        tests: &[
            "clients_see_nothing_of_a_writer_that_is_lost",
            "a_repeat_gets_the_first_answer",
            "a_repeat_after_a_lost_answer_is_done_once",
            "a_repeat_of_i_start_is_not_answered_from_the_stored_answer",
            "a_repeated_claim_and_begin_gets_the_same_yes_and_a_late_one_is_refused",
            "an_answer_goes_when_its_client_has_it_and_a_late_copy_is_refused",
            "an_id_is_refused_for_7_days_after_its_run_was_removed",
            "clients_see_nothing_of_a_keeper_that_is_killed_and_started_again",
        ],
        open: "",
    },
    Rule {
        says: "A worker starts code in two steps, with a time limit",
        tests: &[
            "a_late_worker_changes_nothing_after_the_run_was_given_to_another",
            "a_yes_to_a_start_that_comes_late_counts_as_no_and_the_store_hears_it",
            "a_start_whose_yes_came_too_late_is_pending_and_overdue",
            "a_repeated_start_gets_the_same_yes_and_another_one_is_refused",
        ],
        open: "",
    },
    Rule {
        says: "A place confirms only what it has synced; an error is final for that file",
        tests: &[
            "it_is_noticed_when_a_failed_sync_is_taken_for_a_good_one",
            "an_error_of_a_sync_is_final_and_the_cache_is_not_believed_afterwards",
            "an_error_of_a_write_is_final",
            "a_failed_sync_ends_the_folder_and_the_only_place_stops",
            "a_failed_sync_is_final_and_nothing_in_it_is_answered",
            "a_failed_sync_costs_only_what_was_not_synced_also_without_a_crash",
        ],
        open: "Power cuts and failed syncs are those of a simulated disk.",
    },
    Rule {
        says: "A frame is whole or absent, and the log is never cut in silence",
        tests: &[
            "a_bad_disk_leads_to_a_refusal_or_a_report_and_never_to_silence",
            "every_flipped_bit_of_a_log_is_told_and_costs_one_frame_and_not_the_start",
            "every_flipped_bit_is_found",
            "an_unfinished_frame_at_the_end_is_dropped_and_told_and_never_written_over",
            "damage_before_a_synced_frame_is_reported_and_not_cut",
            "damage_in_the_last_synced_frame_is_no_unfinished_write",
            "damage_that_a_proven_snapshot_covers_does_not_stop_the_start",
            "damage_in_a_closed_file_is_found_on_schedule_and_does_not_stop_the_store",
            "a_frame_cut_at_any_byte_is_dropped_and_a_second_cut_too",
        ],
        open: "That the live runs of a lost body are set aside.",
    },
    Rule {
        says: "Files grow at the end or are written once, and a list names them all",
        tests: &[
            "the_list_names_a_file_before_it_gets_a_frame_at_every_crash",
            "closed_log_files_never_change_and_no_file_is_used_again",
            "the_list_is_kept_twice_and_one_good_copy_is_enough",
            "a_file_with_frames_that_no_list_names_stops_the_start",
            "a_frame_set_aside_never_comes_back_and_its_bytes_stay",
            "a_named_file_is_there_whole_or_not_at_all",
            "every_flipped_bit_in_one_copy_of_the_list_is_mended_from_the_other",
            "a_log_file_whose_rename_was_lost_is_not_deleted",
        ],
        open: "",
    },
    Rule {
        says: "A snapshot is proven before anything is deleted",
        tests: &[
            "old_log_files_go_only_behind_a_proven_snapshot_and_without_live_texts",
            "a_snapshot_taken_during_changes_is_repaired_by_the_log",
            "only_closed_files_before_the_position_are_deleted",
            "a_run_that_somebody_needs_stays_live",
        ],
        open: "The proof is made by the same process, where the design asks for another one.",
    },
    Rule {
        says: "With a bucket every write is conditional, and a marker closes the old log",
        tests: &[
            "after_the_marker_no_frame_of_the_old_writer_is_part_of_the_log",
            "a_late_write_of_the_old_writer_meets_the_marker",
            "a_new_writer_goes_on_where_the_log_in_the_bucket_was_closed",
            "a_bucket_that_lacks_accepted_frames_stops_the_new_writer",
            "after_an_unclear_answer_the_object_is_read_back",
            "a_bucket_that_does_not_keep_conditions_is_named",
            "the_buckets_log_is_compared_with_the_writers",
            "epoch_and_snapshot_pointer_are_one_object",
            "only_what_the_named_snapshot_covers_is_deleted_and_never_a_marker",
        ],
        open: "The bucket is in memory; no test talks to a real one.",
    },
    Rule {
        says: "Everything is read again on a schedule",
        tests: &[
            "the_scrub_finds_damage_in_every_closed_file_and_it_can_be_repaired",
            "damage_in_a_closed_file_is_found_on_schedule_and_does_not_stop_the_store",
            "a_damaged_closed_log_file_comes_from_the_other_keeper",
            "a_damaged_folder_is_given_up_when_another_keeper_has_the_store",
        ],
        open: "Damage that a keeper of a group finds while it runs; the test finds it at \
               a start.",
    },
    Rule {
        says: "Bytes are bounded; over a budget only submits are refused",
        tests: &[
            "over_a_budget_submits_are_refused_and_everything_else_goes_on",
            "without_room_on_the_disk_answers_wait_and_nothing_is_lost",
            "a_payload_over_the_budget_of_the_disk_is_refused",
            "a_copy_without_room_for_a_frame_that_the_others_accept_goes_on_when_there_is_room",
            "a_payload_file_is_there_when_its_answer_says_so",
            "no_row_names_a_file_that_is_not_there",
            "a_payload_that_a_row_names_is_there",
            "a_list_longer_than_a_slice_comes_whole_and_in_order",
            "a_full_disk_costs_the_call_and_nothing_else",
            "large_frames_that_wait_for_their_check_are_bounded_by_bytes",
            "a_new_keeper_gets_the_whole_store_with_its_payloads_before_it_is_listed",
        ],
        open: "That a keeper that cannot hold the budgets is not listed.",
    },
    Rule {
        says: "Formats change in steps",
        tests: &[
            "only_the_writer_raises_the_format",
            "a_frame_of_a_newer_layout_is_refused_and_not_called_cut",
            "a_cut_or_newer_list_of_changes_is_an_error_not_a_guess",
            "a_keeper_with_a_wrong_clock_or_an_old_program_is_passed_over",
            "a_program_that_cannot_read_the_store_is_not_forced_and_says_why",
        ],
        open: "There is one format so far: no test goes from one to the next, \
               or waits the 72 hours.",
    },
    Rule {
        says: "Every kind of call has a bound on the state thread",
        tests: &[
            "a_run_that_very_many_wait_for_ends_in_a_bounded_step",
            "very_many_runs_that_are_due_at_once_hold_up_nobody_else",
            "a_purge_goes_in_slices_and_leaves_nothing",
            "a_block_is_stored_as_a_whole_and_its_repeat_changes_nothing",
            "holds_and_sweeps_go_in_slices_and_the_counts_stay_right",
            "the_answers_of_a_client_that_is_gone_go_in_slices",
            "a_list_longer_than_one_answer_comes_whole",
            "a_member_that_ends_does_not_write_the_whole_join_again",
            "a_walk_over_very_many_that_do_not_fit_goes_on_in_the_next_page",
        ],
        open: "The 2 ms themselves: `examples/speed.rs` measures them, by hand.",
    },
];

/// The sources of these crates that lie beside this one.
fn sources() -> Vec<PathBuf> {
    fn walk(folder: &Path, into: &mut Vec<PathBuf>) {
        for entry in fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(&path, into);
            } else if path.extension().is_some_and(|kind| kind == "rs") {
                into.push(path);
            }
        }
    }
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let mut files = Vec::new();
    for folder in [
        "rustvello-celler-log/src",
        "rustvello-celler-repl/src",
        "rustvello-celler/src",
        "rustvello-celler/tests",
    ] {
        walk(&crates.join(folder), &mut files);
    }
    files
}

/// The tests in a source file, and whether each runs by default.
fn tests_in(text: &str) -> BTreeMap<String, bool> {
    let mut found = BTreeMap::new();
    let (mut is_test, mut runs) = (false, true);
    for line in text.lines().map(str::trim) {
        if line.starts_with("#[test]") || line.starts_with("#[tokio::test") {
            (is_test, runs) = (true, true);
        } else if line.starts_with("#[ignore") {
            runs = false;
        } else if let Some(name) = line
            .trim_start_matches("async ")
            .strip_prefix("fn ")
            .and_then(|rest| rest.split_once('('))
            .map(|(name, _)| name)
        {
            if std::mem::take(&mut is_test) {
                found.insert(name.to_owned(), runs);
            }
            runs = true;
        }
    }
    found
}

#[test]
fn every_test_that_a_rule_names_is_there_and_runs() {
    let mut there = BTreeMap::new();
    for file in sources() {
        there.extend(tests_in(&fs::read_to_string(file).unwrap()));
    }
    let mut wrong = Vec::new();
    for (n, rule) in RULES.iter().enumerate() {
        for name in rule.tests {
            match there.get(*name) {
                Some(true) => {}
                Some(false) => wrong.push(format!("rule {}: {name} is ignored", n + 1)),
                None => wrong.push(format!("rule {}: there is no test {name}", n + 1)),
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A file that no `mod` line names is part of no program, and its tests never run.
#[test]
fn every_file_of_tests_is_part_of_its_program() {
    let tests = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests");
    for program in ["store", "keepers"] {
        let folder = tests.join(program);
        let main = fs::read_to_string(folder.join("main.rs")).unwrap();
        for entry in fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_stem().unwrap_or_default().to_string_lossy();
            let is_part = path.is_dir() || path.extension().is_some_and(|kind| kind == "rs");
            if is_part && name != "main" {
                let line = format!("\nmod {name};\n");
                assert!(main.contains(&line), "{program}/main.rs has no {line:?}");
            }
        }
    }
}

#[test]
fn every_rule_names_its_tests_once() {
    for (n, rule) in RULES.iter().enumerate() {
        let names: BTreeSet<&&str> = rule.tests.iter().collect();
        assert_eq!(
            names.len(),
            rule.tests.len(),
            "rule {}: {}",
            n + 1,
            rule.says
        );
        assert!(
            !names.is_empty(),
            "rule {}: {}: {}",
            n + 1,
            rule.says,
            rule.open
        );
    }
}
