# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from datetime import timedelta

import monarch
import pytest
from isolate_in_subprocess import isolate_in_subprocess
from monarch._rust_bindings.monarch_hyperactor.channel import BindSpec, ChannelTransport
from monarch._rust_bindings.monarch_hyperactor.supervision import SupervisionError
from monarch.actor import Actor, endpoint, this_host
from monarch.config import configured, get_duration, get_global_config
from rdma_test_utils import requires_native_rdma


class Chunker(Actor):
    def __init__(self):
        self.chunks = []

    @endpoint
    def process_chunks(self, chunks):
        self.chunks = chunks
        return len(chunks)


class RdmaTargetProbe(Actor):
    @endpoint
    def rdma_ibverbs_target(self) -> str:
        return get_global_config()["rdma_ibverbs_target"]


def test_get_set_transport() -> None:
    for transport in (
        ChannelTransport.Unix,
        ChannelTransport.TcpWithLocalhost,
        ChannelTransport.TcpWithHostname,
        ChannelTransport.MetaTlsWithHostname,
    ):
        with configured(default_transport=transport) as config:
            assert config["default_transport"] == BindSpec(transport)
    with configured(default_transport="tcp") as config:
        assert config["default_transport"] == BindSpec(ChannelTransport.TcpWithHostname)
    # Succeed even if we don't specify the transport, but does not change the
    # previous value.
    with configured() as config:
        assert config["default_transport"] == BindSpec(ChannelTransport.Unix)
    with pytest.raises(TypeError):
        with configured(default_transport=42):  # type: ignore
            pass
    with pytest.raises(TypeError):
        with configured(default_transport={}):  # type: ignore
            pass


def test_get_set_explicit_transport() -> None:
    # Test explicit transport with a TCP address
    with configured(default_transport="tcp://127.0.0.1:8080") as config:
        assert config["default_transport"] == BindSpec("tcp://127.0.0.1:8080")

    # Test that invalid explicit transport strings raise an error
    with pytest.raises(ValueError):
        with configured(default_transport="invalid://scheme"):
            pass

    # Test that random strings (not ZMQ URL format) raise an error
    with pytest.raises(ValueError):
        with configured(default_transport="random_string"):
            pass


def test_nonexistent_config_key() -> None:
    with pytest.raises(ValueError):
        with configured(does_not_exist=42):  # type: ignore
            pass


def test_get_set_multiple() -> None:
    with configured(default_transport=ChannelTransport.TcpWithLocalhost):
        with configured(
            enable_log_forwarding=True, enable_file_capture=True, tail_log_lines=100
        ) as config:
            assert config["enable_log_forwarding"]
            assert config["enable_file_capture"]
            assert config["tail_log_lines"] == 100
            assert config["default_transport"] == BindSpec(
                ChannelTransport.TcpWithLocalhost
            )
    # Make sure the previous values are restored.
    config = get_global_config()
    assert not config["enable_log_forwarding"]
    assert not config["enable_file_capture"]
    assert config["tail_log_lines"] == 0
    assert config["default_transport"] == BindSpec(ChannelTransport.Unix)


@requires_native_rdma
@isolate_in_subprocess
def test_rdma_ibverbs_target_round_trip_and_propagation() -> None:
    assert get_global_config()["rdma_ibverbs_target"] == ""

    target = "nic:mlx5_0"
    with configured(rdma_ibverbs_target=target) as config:
        assert config["rdma_ibverbs_target"] == target

        proc = this_host().spawn_procs()
        probe = proc.spawn("rdma_target_probe", RdmaTargetProbe)
        assert probe.rdma_ibverbs_target.call_one().get() == target

    assert get_global_config()["rdma_ibverbs_target"] == ""


@requires_native_rdma
def test_rdma_peer_device_affinity_round_trip() -> None:
    assert get_global_config()["rdma_peer_device_affinity"] == ""

    for policy in ("any", "match_name", "groups:mlx5_0,mlx5_1|mlx5_2,mlx5_3"):
        with configured(rdma_peer_device_affinity=policy) as config:
            assert config["rdma_peer_device_affinity"] == policy

    assert get_global_config()["rdma_peer_device_affinity"] == ""


@requires_native_rdma
def test_rdma_max_nics_per_buffer_round_trip() -> None:
    assert get_global_config()["rdma_max_nics_per_buffer"] == None

    with configured(rdma_max_nics_per_buffer=4) as config:
        assert config["rdma_max_nics_per_buffer"] == 4

    assert get_global_config()["rdma_max_nics_per_buffer"] == None

    # The attribute is non-zero, so zero is rejected rather than silently
    # meaning "no NIC".
    with pytest.raises(ValueError):
        with configured(rdma_max_nics_per_buffer=0):
            pass


@requires_native_rdma
def test_rdma_runtime_worker_threads_round_trip() -> None:
    assert get_global_config()["rdma_runtime_worker_threads"] == 4

    with configured(rdma_runtime_worker_threads=16) as config:
        assert config["rdma_runtime_worker_threads"] == 16

    assert get_global_config()["rdma_runtime_worker_threads"] == 4


def test_pyspy_bin_round_trip() -> None:
    # Empty means the mesh admin py-spy path falls back to PATH.
    assert get_global_config()["pyspy_bin"] == ""

    path = "/tmp/py-spy"
    with configured(pyspy_bin=path) as config:
        assert config["pyspy_bin"] == path

    assert get_global_config()["pyspy_bin"] == ""


@isolate_in_subprocess
def test_codec_max_frame_length_exceeds_default() -> None:
    """Test that sending 4 chunks of 256KiB fails with a 1 MiB limit."""

    oneMiB = 1024 * 1024
    chunk_size = oneMiB // 4

    with configured(codec_max_frame_length=oneMiB):
        config = get_global_config()
        assert config["codec_max_frame_length"] == oneMiB

        monarch.actor.unhandled_fault_hook = lambda failure: None
        # The raw chunk data totals 1 MiB, so serialization overhead should
        # push the frame over the configured limit.
        proc = this_host().spawn_procs()
        chunks = [bytes(chunk_size) for _ in range(4)]

        chunker = proc.spawn("chunker", Chunker)
        with pytest.raises(SupervisionError):
            chunker.process_chunks.call_one(chunks).get()


def test_codec_max_frame_length_with_increased_limit() -> None:
    """Test that increasing the limit allows the same payload through."""

    oneMiB = 1024 * 1024
    chunk_size = oneMiB // 4
    increased_limit = 2 * oneMiB

    with configured(codec_max_frame_length=increased_limit):
        config = get_global_config()
        assert config["codec_max_frame_length"] == increased_limit

        proc = this_host().spawn_procs()
        chunks = [bytes(chunk_size) for _ in range(4)]
        chunker = proc.spawn("chunker", Chunker)
        result = chunker.process_chunks.call_one(chunks).get()

        assert result == 4


def test_duration_config_basic() -> None:
    """Test setting and getting Duration configuration values."""
    # Test with seconds format
    with configured(
        host_spawn_ready_timeout="300s",
        message_delivery_timeout="60s",
        mesh_proc_spawn_max_idle="120s",
    ) as config:
        assert config["host_spawn_ready_timeout"] == "5m"
        assert config["message_delivery_timeout"] == "1m"
        assert config["mesh_proc_spawn_max_idle"] == "2m"

    # Verify values are restored to defaults after context exits
    config = get_global_config()
    assert config["host_spawn_ready_timeout"] == "30s"
    assert config["message_delivery_timeout"] == "30s"
    assert config["mesh_proc_spawn_max_idle"] == "30s"


def test_get_duration_reads_a_timedelta() -> None:
    """`get_duration` returns the effective duration as a `timedelta`,
    truncating below a microsecond, and refuses keys that aren't durations."""
    assert get_duration("message_delivery_timeout") == timedelta(seconds=30)
    with configured(message_delivery_timeout="1m 30s"):
        assert get_duration("message_delivery_timeout") == timedelta(seconds=90)
    with configured(message_delivery_timeout="1500ns"):
        assert get_duration("message_delivery_timeout") == timedelta(microseconds=1)
    with pytest.raises(KeyError):
        get_duration("no_such_key")
    for name in ("mesh_orphan_timeout", "enable_log_forwarding"):
        with pytest.raises(TypeError):
            get_duration(name)


def test_duration_config_formats() -> None:
    """Test Duration configuration with different humantime formats."""
    test_cases = [
        ("30s", "30s"),  # seconds
        ("5m", "5m"),  # minutes
        ("2h", "2h"),  # hours
        ("90s", "1m 30s"),  # overflow seconds to minutes
        ("1h 30m", "1h 30m"),  # compound duration with space
        ("1h30m", "1h 30m"),  # compound duration without space
    ]

    for input_val, expected_val in test_cases:
        with configured(host_spawn_ready_timeout=input_val) as config:
            assert config["host_spawn_ready_timeout"] == expected_val


def test_duration_config_invalid_format() -> None:
    """Test that invalid Duration formats raise errors."""
    with pytest.raises(TypeError, match="Invalid duration format"):
        with configured(host_spawn_ready_timeout="invalid"):
            pass

    with pytest.raises(TypeError, match="Invalid duration format"):
        with configured(message_delivery_timeout="30"):  # missing unit
            pass

    with pytest.raises(TypeError, match="Invalid duration format"):
        with configured(mesh_proc_spawn_max_idle="abc123"):
            pass


def test_duration_config_type_error() -> None:
    """Test that non-string values for Duration config raise TypeError."""
    with pytest.raises(TypeError):
        with configured(host_spawn_ready_timeout=30):  # type: ignore
            pass

    with pytest.raises(TypeError):
        with configured(message_delivery_timeout=30.5):  # type: ignore
            pass


def test_duration_config_multiple() -> None:
    """Test setting multiple Duration configs together with other configs."""
    with configured(
        default_transport=ChannelTransport.TcpWithLocalhost,
        host_spawn_ready_timeout="10m",
        message_delivery_timeout="5m",
        mesh_proc_spawn_max_idle="2m",
        enable_log_forwarding=True,
        tail_log_lines=100,
    ) as config:
        assert config["default_transport"] == BindSpec(
            ChannelTransport.TcpWithLocalhost
        )
        assert config["host_spawn_ready_timeout"] == "10m"
        assert config["message_delivery_timeout"] == "5m"
        assert config["mesh_proc_spawn_max_idle"] == "2m"
        assert config["enable_log_forwarding"]
        assert config["tail_log_lines"] == 100

    # Verify all values are restored
    config = get_global_config()
    assert config["default_transport"] == BindSpec(ChannelTransport.Unix)
    assert config["host_spawn_ready_timeout"] == "30s"
    assert config["message_delivery_timeout"] == "30s"
    assert config["mesh_proc_spawn_max_idle"] == "30s"
    assert not config["enable_log_forwarding"]
    assert config["tail_log_lines"] == 0


@pytest.mark.parametrize(
    "param_name,test_value,expected_value,default_value",
    [
        # Hyperactor timeouts and message handling
        ("actor_monitor_request_timeout", "15s", "15s", "20s"),
        ("process_exit_timeout", "20s", "20s", "10s"),
        ("message_ack_time_interval", "2s", "2s", "500ms"),
        ("split_max_buffer_age", "100ms", "100ms", "50ms"),
        ("stop_actor_timeout", "15s", "15s", "10s"),
        ("cleanup_timeout", "25s", "25s", "3s"),
        ("channel_net_rx_buffer_full_check_interval", "200ms", "200ms", "5s"),
        # Mesh bootstrap config
        ("mesh_terminate_timeout", "20s", "20s", "10s"),
        # Proc mesh timeouts
        ("data_supervision_timeout", "45s", "45s", "30s"),
        ("actor_spawn_max_idle", "45s", "45s", "30s"),
        ("get_actor_state_max_idle", "90s", "1m 30s", "30s"),
        ("supervision_watchdog_timeout", "90s", "1m 30s", "2m"),
        # Host mesh timeouts
        ("proc_stop_max_idle", "45s", "45s", "30s"),
        ("get_proc_state_max_idle", "90s", "1m 30s", "1m"),
        # Mesh attach
        ("mesh_attach_config_timeout", "20s", "20s", "1m"),
    ],
)
def test_duration_params(param_name, test_value, expected_value, default_value):
    """Test all new duration configuration parameters."""
    # Verify default value
    config = get_global_config()
    assert config[param_name] == default_value

    # Set new value and verify
    with configured(**{param_name: test_value}) as config:
        assert config[param_name] == expected_value

    # Verify restoration to default
    config = get_global_config()
    assert config[param_name] == default_value


@pytest.mark.parametrize(
    "param_name,test_value,default_value",
    [
        # Hyperactor message handling
        ("message_ack_every_n_messages", 500, 1000),
        ("message_ttl_default", 20, 64),
        ("split_max_buffer_size", 2048, 5),
        # Mesh bootstrap config
        ("mesh_terminate_concurrency", 32, 16),
        # Runtime and buffering
        ("small_write_threshold", 512, 256),
        # Mesh config (usize::MAX doesn't have a fixed value, skip default check)
        ("max_cast_dimension_size", 32, 16),
        # Logging config
        ("read_log_buffer", 16384, 100),
    ],
)
def test_integer_params(param_name, test_value, default_value):
    """Test all new integer configuration parameters."""
    # Verify default value
    config = get_global_config()
    assert config[param_name] == default_value

    # Set new value and verify
    with configured(**{param_name: test_value}) as config:
        assert config[param_name] == test_value

    # Verify restoration to default
    config = get_global_config()
    assert config[param_name] == default_value


@pytest.mark.parametrize(
    "param_name,default_value",
    [
        # Hyperactor message handling
        ("enable_dest_actor_reordering_buffer", True),
        # Mesh bootstrap config
        ("mesh_bootstrap_enable_pdeathsig", True),
        # Logging config
        ("force_file_log", False),
        ("prefix_with_rank", True),
    ],
)
def test_boolean_params(param_name, default_value):
    """Test all new boolean configuration parameters."""
    # Verify default value
    config = get_global_config()
    assert config[param_name] == default_value

    # Set to opposite value and verify
    with configured(**{param_name: not default_value}) as config:
        assert config[param_name] == (not default_value)

    # Verify restoration to default
    config = get_global_config()
    assert config[param_name] == default_value


def test_float_param_message_latency_sampling_rate():
    """Test message_latency_sampling_rate float parameter."""
    # Verify default value (0.01, using approx for f32 precision)
    config = get_global_config()
    assert config["message_latency_sampling_rate"] == pytest.approx(0.01, rel=1e-5)

    # Test various valid sampling rates
    test_values = [0.0, 0.1, 0.5, 0.99, 1.0]
    for rate in test_values:
        with configured(message_latency_sampling_rate=rate) as config:
            assert config["message_latency_sampling_rate"] == pytest.approx(
                rate, rel=1e-5
            )

    # Verify restoration
    config = get_global_config()
    assert config["message_latency_sampling_rate"] == pytest.approx(0.01, rel=1e-5)


def test_encoding_param():
    """Test default_encoding enum parameter with valid encodings."""
    from monarch._rust_bindings.monarch_hyperactor.config import Encoding

    # Verify default value
    config = get_global_config()
    assert config["default_encoding"] == Encoding.Multipart

    # Test all valid encodings
    valid_encodings = [Encoding.Bincode, Encoding.Json, Encoding.Multipart]
    for encoding in valid_encodings:
        with configured(default_encoding=encoding) as config:
            assert config["default_encoding"] == encoding

    # Verify restoration
    config = get_global_config()
    assert config["default_encoding"] == Encoding.Multipart


def test_encoding_param_invalid():
    """Test that invalid encoding values raise errors."""
    # Strings aren't expected
    with pytest.raises(TypeError):
        with configured(default_encoding="bincode"):
            pass

    # Neither are numbers
    with pytest.raises(TypeError):
        with configured(default_encoding=123):
            pass


def test_all_params_together():
    """Test setting all 28 config parameters simultaneously."""
    from monarch._rust_bindings.monarch_hyperactor.config import Encoding

    with configured(
        # Hyperactor timeouts and message handling
        process_exit_timeout="20s",
        message_ack_time_interval="2s",
        message_ack_every_n_messages=500,
        message_ttl_default=20,
        split_max_buffer_size=2048,
        split_max_buffer_age="100ms",
        stop_actor_timeout="15s",
        cleanup_timeout="25s",
        default_encoding=Encoding.Json,
        channel_net_rx_buffer_full_check_interval="200ms",
        message_latency_sampling_rate=0.5,
        enable_dest_actor_reordering_buffer=True,
        # Mesh bootstrap config
        mesh_bootstrap_enable_pdeathsig=False,
        mesh_terminate_concurrency=16,
        mesh_terminate_timeout="20s",
        # Runtime and buffering
        small_write_threshold=512,
        # Mesh config
        max_cast_dimension_size=2048,
        # Logging config
        read_log_buffer=16384,
        force_file_log=True,
        prefix_with_rank=True,
        # Proc mesh timeouts
        actor_spawn_max_idle="45s",
        get_actor_state_max_idle="90s",
        supervision_watchdog_timeout="90s",
        # Host mesh timeouts
        proc_stop_max_idle="45s",
        get_proc_state_max_idle="90s",
        # Mesh attach
        mesh_attach_config_timeout="20s",
        # Mesh admin
        mesh_admin_addr="[::]:8080",
    ) as config:
        # Verify all values are set correctly
        assert config["process_exit_timeout"] == "20s"
        assert config["message_ack_time_interval"] == "2s"
        assert config["message_ack_every_n_messages"] == 500
        assert config["message_ttl_default"] == 20
        assert config["split_max_buffer_size"] == 2048
        assert config["split_max_buffer_age"] == "100ms"
        assert config["stop_actor_timeout"] == "15s"
        assert config["cleanup_timeout"] == "25s"
        assert config["default_encoding"] == Encoding.Json
        assert config["channel_net_rx_buffer_full_check_interval"] == "200ms"
        assert config["message_latency_sampling_rate"] == pytest.approx(0.5, rel=1e-5)
        assert config["enable_dest_actor_reordering_buffer"] is True
        assert config["mesh_bootstrap_enable_pdeathsig"] is False
        assert config["mesh_terminate_concurrency"] == 16
        assert config["mesh_terminate_timeout"] == "20s"
        assert config["small_write_threshold"] == 512
        assert config["max_cast_dimension_size"] == 2048
        assert config["read_log_buffer"] == 16384
        assert config["force_file_log"] is True
        assert config["prefix_with_rank"] is True
        assert config["actor_spawn_max_idle"] == "45s"
        assert config["get_actor_state_max_idle"] == "1m 30s"
        assert config["supervision_watchdog_timeout"] == "1m 30s"
        assert config["proc_stop_max_idle"] == "45s"
        assert config["get_proc_state_max_idle"] == "1m 30s"
        assert config["mesh_attach_config_timeout"] == "20s"
        assert config["mesh_admin_addr"] == "[::]:8080"

    # Verify all values are restored to defaults
    config = get_global_config()
    assert config["process_exit_timeout"] == "10s"
    assert config["message_ack_time_interval"] == "500ms"
    assert config["message_ack_every_n_messages"] == 1000
    assert config["message_ttl_default"] == 64
    assert config["split_max_buffer_size"] == 5
    assert config["split_max_buffer_age"] == "50ms"
    assert config["stop_actor_timeout"] == "10s"
    assert config["cleanup_timeout"] == "3s"
    assert config["default_encoding"] == Encoding.Multipart
    assert config["channel_net_rx_buffer_full_check_interval"] == "5s"
    assert config["message_latency_sampling_rate"] == pytest.approx(0.01, rel=1e-5)
    assert config["enable_dest_actor_reordering_buffer"] is True
    assert config["mesh_bootstrap_enable_pdeathsig"] is True
    assert config["mesh_terminate_concurrency"] == 16
    assert config["mesh_terminate_timeout"] == "10s"
    assert config["small_write_threshold"] == 256
    assert config["max_cast_dimension_size"] == 16
    assert config["read_log_buffer"] == 100
    assert config["force_file_log"] is False
    assert config["prefix_with_rank"] is True
    assert config["actor_spawn_max_idle"] == "30s"
    assert config["get_actor_state_max_idle"] == "30s"
    assert config["supervision_watchdog_timeout"] == "2m"
    assert config["proc_stop_max_idle"] == "30s"
    assert config["get_proc_state_max_idle"] == "1m"
    assert config["mesh_attach_config_timeout"] == "1m"
    assert config["mesh_admin_addr"] == "[::]:1729"


def test_channel_transport_pickle() -> None:
    import pickle

    for transport in (
        ChannelTransport.Unix,
        ChannelTransport.TcpWithLocalhost,
        ChannelTransport.TcpWithHostname,
        ChannelTransport.MetaTlsWithHostname,
        ChannelTransport.MetaTlsWithIpV6,
        ChannelTransport.Tls,
        ChannelTransport.Local,
    ):
        assert pickle.loads(pickle.dumps(transport)) == transport


def test_params_type_errors():
    """Test that type errors are raised for incorrect parameter types."""
    # Duration param with wrong type
    with pytest.raises(TypeError):
        with configured(process_exit_timeout=30):  # type: ignore
            pass

    # Integer param with wrong type
    with pytest.raises(TypeError):
        with configured(message_ack_every_n_messages="100"):  # type: ignore
            pass

    # Boolean param with wrong type
    with pytest.raises(TypeError):
        with configured(enable_dest_actor_reordering_buffer="true"):  # type: ignore
            pass

    # Float param with wrong type
    with pytest.raises(TypeError):
        with configured(message_latency_sampling_rate="0.5"):  # type: ignore
            pass
