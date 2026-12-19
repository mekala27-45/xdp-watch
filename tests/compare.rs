use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::Write;
use std::process::{Command, Output, Stdio};

const PAIR: &str = "compare --max-flows 1 --candidate-flows 2";
const TRACE: &str = include_str!("../examples/capacity.txt");

fn invoke(command: &str, input: &[u8]) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_xdp-watch"))
        .args(command.split_whitespace())
        .args(["--rate", "1", "--burst", "1", "--idle-secs", "1"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(input).unwrap();
    child.wait_with_output().unwrap()
}

fn run(command: &str, input: &str) -> String {
    let output = invoke(command, input.as_bytes());
    assert!(output.status.success(), "{output:?}");
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn a_larger_table_can_change_which_packets_get_through() {
    let expected = concat!(
        "baseline,candidate,packets\n",
        "allow,allow,1\n",
        "allow,rate_limited,1\n",
        "allow,at_capacity,0\n",
        "rate_limited,allow,0\n",
        "rate_limited,rate_limited,0\n",
        "rate_limited,at_capacity,0\n",
        "at_capacity,allow,1\n",
        "at_capacity,rate_limited,1\n",
        "at_capacity,at_capacity,0\n",
    );
    assert_eq!(run(PAIR, TRACE), expected);
}

#[test]
fn a_rate_limited_hit_refreshes_idle_time_in_both_tables() {
    // A's first packet is 1 s old when C arrives, but its last hit is only 500 ms old.
    let input = concat!(
        "0 udp 127.0.0.1:4000 127.0.0.1:9000\n",
        "500 udp 127.0.0.1:4000 127.0.0.1:9000\n",
        "999 udp 127.0.0.1:4001 127.0.0.1:9000\n",
        "1000 udp 127.0.0.1:4002 127.0.0.1:9000\n",
    );
    let nonzero = |trace: &str| {
        run(PAIR, trace)
            .lines()
            .skip(1)
            .filter(|row| !row.ends_with(",0"))
            .map(String::from)
            .collect::<Vec<_>>()
    };
    let mut expected = [
        "allow,allow,1",
        "rate_limited,rate_limited,1",
        "at_capacity,allow,1",
        "at_capacity,at_capacity,1",
    ];
    assert_eq!(nonzero(input), expected);

    // At 1,500 ms, A expires in both tables. The previous miss did not reserve C.
    let retry = format!("{input}1500 udp 127.0.0.1:4002 127.0.0.1:9000\n");
    expected[0] = "allow,allow,2";
    assert_eq!(nonzero(&retry), expected);
}

#[test]
fn empty_trace_reports_all_nine_zeroes() {
    let csv = run(PAIR, "# no packets\n\n");
    assert_eq!(csv.lines().count(), 10);
    assert!(csv.lines().skip(1).all(|row| row.ends_with(",0")));
}

#[test]
fn errors_do_not_emit_partial_comparisons() {
    for bad in [
        "999 udp 127.0.0.1:4000 127.0.0.1:9000",
        "1100 invalid",
        &"x".repeat(1025),
    ] {
        let result = invoke(PAIR, format!("{TRACE}{bad}\n").as_bytes());
        assert!(!result.status.success());
        assert!(result.stdout.is_empty());
        assert!(String::from_utf8_lossy(&result.stderr).contains("line 5"));
    }
}

fn decisions(output: &str) -> Vec<&str> {
    output
        .lines()
        .take_while(|line| !line.starts_with("allowed="))
        .map(|line| line.split_once(' ').unwrap().1)
        .collect()
}

#[test]
fn compare_matches_two_independent_replays() {
    let mut input = String::from("# three flows with repeated timestamps\n\n");
    for i in 0..48 {
        let t = (i / 2) * 275;
        let port = 4000 + (i * i + i / 5) % 3;
        writeln!(input, "{t} udp 127.0.0.1:{port} 127.0.0.1:9000").unwrap();
    }

    let a = run("replay --max-flows 1", &input);
    let b = run("replay --max-flows 2", &input);
    for (command, from, to) in [
        (PAIR, &a, &b),
        ("compare --max-flows 2 --candidate-flows 1", &b, &a),
        ("compare --max-flows 2 --candidate-flows 2", &b, &b),
    ] {
        let left = decisions(from);
        let right = decisions(to);
        assert_eq!((left.len(), right.len()), (48, 48));
        let mut expected = BTreeMap::new();
        for key in left.into_iter().zip(right) {
            *expected.entry(key).or_insert(0_u64) += 1;
        }
        let csv = run(command, &input);
        let mut lines = csv.lines();
        assert_eq!(lines.next(), Some("baseline,candidate,packets"));
        let mut actual = BTreeMap::new();
        for line in lines {
            let (before, rest) = line.split_once(',').unwrap();
            let (after, count) = rest.split_once(',').unwrap();
            let prior = actual.insert((before, after), count.parse::<u64>().unwrap());
            assert_eq!(prior, None);
        }
        assert_eq!(actual.len(), 9);
        actual.retain(|_, count| *count != 0);
        assert_eq!(actual, expected);
    }
}
