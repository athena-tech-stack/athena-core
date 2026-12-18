-- 0001_core_baseline.sql
-- Complete schema for a fresh Athena Core installation.
-- This pre-launch baseline intentionally has no upgrade compatibility path.

--
-- PostgreSQL database dump
--


-- Dumped from database version 16.14
-- Dumped by pg_dump version 16.14

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

--
-- Name: loginsessionstatus; Type: TYPE; Schema: public; Owner: -
--

CREATE TYPE public.loginsessionstatus AS ENUM (
    'pending',
    'approved',
    'denied',
    'claimed',
    'expired'
);


--
-- Name: notify_session_pending_request_receipt_change(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.notify_session_pending_request_receipt_change() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    target_turn_id uuid;
    target_transcript_id uuid;
BEGIN
    target_turn_id := CASE WHEN TG_OP = 'DELETE' THEN OLD.turn_id ELSE NEW.turn_id END;
    SELECT transcript_id INTO target_transcript_id
      FROM public.session_turns
     WHERE id = target_turn_id;
    IF target_transcript_id IS NOT NULL THEN
        PERFORM pg_notify('athena_session_receipt_changes', target_transcript_id::text);
    END IF;
    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    END IF;
    RETURN NEW;
END;
$$;


--
-- Name: notify_session_turn_receipt_change(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.notify_session_turn_receipt_change() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    target_transcript_id uuid;
BEGIN
    target_transcript_id := CASE WHEN TG_OP = 'DELETE' THEN OLD.transcript_id ELSE NEW.transcript_id END;
    PERFORM pg_notify('athena_session_receipt_changes', target_transcript_id::text);
    IF TG_OP = 'UPDATE' AND OLD.transcript_id IS DISTINCT FROM NEW.transcript_id THEN
        PERFORM pg_notify('athena_session_receipt_changes', OLD.transcript_id::text);
    END IF;
    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    END IF;
    RETURN NEW;
END;
$$;


--
-- Name: project_session_transcript_pending_directives(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.project_session_transcript_pending_directives() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    target_transcript_id uuid;
BEGIN
    target_transcript_id := CASE WHEN TG_OP = 'DELETE' THEN OLD.transcript_id ELSE NEW.transcript_id END;
    UPDATE public.session_transcripts transcript
       SET pending_directive_count = (
           SELECT COUNT(*)::integer
             FROM public.session_directives directive
            WHERE directive.transcript_id = target_transcript_id
              AND directive.status = 'pending'
              AND directive.kind IN ('user_message', 'system_event')
       )
     WHERE transcript.id = target_transcript_id;

    IF TG_OP = 'UPDATE' AND OLD.transcript_id <> NEW.transcript_id THEN
        UPDATE public.session_transcripts transcript
           SET pending_directive_count = (
               SELECT COUNT(*)::integer
                 FROM public.session_directives directive
                WHERE directive.transcript_id = OLD.transcript_id
                  AND directive.status = 'pending'
                  AND directive.kind IN ('user_message', 'system_event')
           )
         WHERE transcript.id = OLD.transcript_id;
    END IF;
    IF TG_OP = 'INSERT' AND NEW.status = 'pending' THEN
        PERFORM pg_notify('athena_session_directives_pending', '');
    ELSIF TG_OP = 'UPDATE'
          AND NEW.status = 'pending'
          AND (OLD.status IS DISTINCT FROM NEW.status
               OR OLD.transcript_id IS DISTINCT FROM NEW.transcript_id
               OR OLD.kind IS DISTINCT FROM NEW.kind) THEN
        PERFORM pg_notify('athena_session_directives_pending', '');
    END IF;
    PERFORM pg_notify('athena_session_receipt_changes', target_transcript_id::text);
    IF TG_OP = 'UPDATE' AND OLD.transcript_id IS DISTINCT FROM NEW.transcript_id THEN
        PERFORM pg_notify('athena_session_receipt_changes', OLD.transcript_id::text);
    END IF;
    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    END IF;
    RETURN NEW;
END;
$$;


--
-- Name: protect_gate_definition_immutability(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.protect_gate_definition_immutability() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NEW.id IS DISTINCT FROM OLD.id
       OR NEW.run_id IS DISTINCT FROM OLD.run_id
       OR (
            NEW.created_by IS DISTINCT FROM OLD.created_by
            AND NOT (OLD.created_by IS NOT NULL AND NEW.created_by IS NULL)
       )
       OR NEW.name IS DISTINCT FROM OLD.name
       OR NEW.description IS DISTINCT FROM OLD.description
       OR NEW.source IS DISTINCT FROM OLD.source
       OR NEW.predicate IS DISTINCT FROM OLD.predicate
       OR NEW.actions IS DISTINCT FROM OLD.actions
       OR NEW.created_at IS DISTINCT FROM OLD.created_at THEN
        RAISE EXCEPTION 'gate definitions are immutable';
    END IF;
    RETURN NEW;
END;
$$;


--
-- Name: protect_gate_wake_target_resolution(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.protect_gate_wake_target_resolution() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NEW.gate_id IS DISTINCT FROM OLD.gate_id
       OR NEW.action_index IS DISTINCT FROM OLD.action_index
       OR NEW.mode IS DISTINCT FROM OLD.mode
       OR NEW.model_route_id IS DISTINCT FROM OLD.model_route_id
       OR NEW.created_at IS DISTINCT FROM OLD.created_at THEN
        RAISE EXCEPTION 'wake targets are immutable except for one-time new_once resolution';
    END IF;

    IF OLD.mode = 'new_once'
       AND NOT OLD.target_resolved
       AND OLD.transcript_id IS NULL
       AND NEW.target_resolved
       AND NEW.transcript_id IS NOT NULL THEN
        RETURN NEW;
    END IF;

    IF OLD.target_resolved
       AND OLD.transcript_id IS NOT NULL
       AND NEW.target_resolved
       AND NEW.transcript_id IS NULL
       AND NOT EXISTS (
           SELECT 1 FROM public.session_transcripts
           WHERE id = OLD.transcript_id
       ) THEN
        RETURN NEW;
    END IF;

    IF NEW.target_resolved IS DISTINCT FROM OLD.target_resolved
       OR NEW.transcript_id IS DISTINCT FROM OLD.transcript_id THEN
        RAISE EXCEPTION 'wake targets are immutable except for one-time new_once resolution';
    END IF;
    RETURN NEW;
END;
$$;


SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: artifact_uploads; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.artifact_uploads (
    id uuid NOT NULL,
    lab_id uuid NOT NULL,
    expected_content_hash character varying(64) NOT NULL,
    expected_size_bytes bigint NOT NULL,
    blob_key text NOT NULL,
    staging_key text,
    mime_type character varying(255),
    status character varying(16) NOT NULL,
    owner_kind character varying(16) NOT NULL,
    created_by uuid,
    execution_attempt_id uuid,
    run_id uuid,
    artifact_id uuid,
    execution_output_id uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    uploaded_at timestamp with time zone,
    finalized_at timestamp with time zone,
    promotion_claim_id uuid,
    promotion_claim_expires_at timestamp with time zone,
    commit_request_digest character varying(64),
    CONSTRAINT artifact_uploads_owner_check CHECK (((((owner_kind)::text = 'user'::text) AND (created_by IS NOT NULL) AND (execution_attempt_id IS NULL) AND (run_id IS NULL)) OR (((owner_kind)::text = 'attempt'::text) AND (created_by IS NULL) AND (execution_attempt_id IS NOT NULL) AND (run_id IS NULL)) OR (((owner_kind)::text = 'run'::text) AND (created_by IS NULL) AND (execution_attempt_id IS NULL) AND (run_id IS NOT NULL)))),
    CONSTRAINT ck_artifact_uploads_commit_request_digest CHECK (((commit_request_digest IS NULL) OR ((commit_request_digest)::text ~ '^[0-9a-f]{64}$'::text))),
    CONSTRAINT artifact_uploads_single_consumer_check CHECK ((NOT ((artifact_id IS NOT NULL) AND (execution_output_id IS NOT NULL))))
);


--
-- Name: artifacts; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.artifacts (
    id uuid NOT NULL,
    producer_attempt_id uuid,
    content_hash character varying(64),
    lab_id uuid NOT NULL,
    run_id uuid,
    node_id text,
    created_by uuid,
    name character varying(255) NOT NULL,
    format character varying(32),
    mime_type character varying(255),
    size_bytes bigint,
    tags character varying[] NOT NULL,
    metadata jsonb NOT NULL,
    source_kind character varying(32) NOT NULL,
    external_uri text,
    provider_connection_id uuid,
    params_hash character varying(64),
    code_sha character varying(40),
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: athena_sessions; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.athena_sessions (
    id uuid NOT NULL,
    lab_id uuid NOT NULL,
    created_by_user_id uuid,
    visible boolean DEFAULT false NOT NULL,
    controller_run_id uuid,
    controller_node_id text,
    title character varying(255) NOT NULL,
    archived_at timestamp with time zone,
    archive_operation_id uuid,
    lifecycle_generation bigint DEFAULT 1 NOT NULL,
    input_tokens bigint NOT NULL,
    output_tokens bigint NOT NULL,
    total_turns bigint NOT NULL,
    total_cost_microusd bigint NOT NULL,
    cache_read_tokens bigint DEFAULT 0 NOT NULL,
    cache_write_tokens bigint DEFAULT 0 NOT NULL,
    reasoning_output_tokens bigint DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    last_activity timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_athena_sessions_archive_fence CHECK ((((archive_operation_id IS NULL) AND (lifecycle_generation = 1)) OR ((archive_operation_id IS NOT NULL) AND (lifecycle_generation >= 2)))),
    CONSTRAINT ck_athena_sessions_controller_provenance CHECK ((((controller_run_id IS NULL) = (controller_node_id IS NULL)) AND ((controller_node_id IS NULL) OR (length(btrim((controller_node_id)::text)) > 0)))),
    CONSTRAINT ck_athena_sessions_extended_usage_nonnegative CHECK (((cache_read_tokens >= 0) AND (cache_write_tokens >= 0) AND (reasoning_output_tokens >= 0))),
    CONSTRAINT ck_athena_sessions_lifecycle_generation CHECK ((lifecycle_generation >= 1))
);


--
-- Name: audit_logs; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.audit_logs (
    id uuid NOT NULL,
    user_id uuid,
    action character varying(100) NOT NULL,
    resource_type character varying(50) NOT NULL,
    resource_id character varying(255) NOT NULL,
    lab_id uuid,
    details text,
    ip_address character varying(45),
    created_at timestamp with time zone NOT NULL
);


--
-- Name: authoring_context_discovery_refresh_claims; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.authoring_context_discovery_refresh_claims (
    materialization_binding_id uuid NOT NULL,
    authoring_context_id uuid NOT NULL,
    compute_endpoint_id uuid NOT NULL,
    connection_generation bigint NOT NULL,
    claim_token uuid NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_authoring_context_discovery_refresh_claims_generation CHECK ((connection_generation > 0))
);


--
-- Name: authoring_context_verification_states; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.authoring_context_verification_states (
    id uuid NOT NULL,
    authoring_context_id uuid NOT NULL,
    last_verified_snapshot_commit_sha character varying(40),
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: authoring_contexts; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.authoring_contexts (
    id uuid NOT NULL,
    lab_id uuid NOT NULL,
    workspace_id uuid NOT NULL,
    repo_id character varying(512) NOT NULL,
    repo_url character varying(512),
    branch_name character varying(255) NOT NULL,
    seed_branch_name character varying(255),
    display_name character varying(255),
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_authoring_contexts_branch_name CHECK (((char_length((branch_name)::text) > 0) AND ((branch_name)::text !~ '^[[:space:]]|[[:space:]]$'::text)))
);


--
-- Name: code_bundle_uploads; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.code_bundle_uploads (
    id uuid NOT NULL,
    lab_id uuid NOT NULL,
    repo_url character varying(512) NOT NULL,
    commit_sha character varying(40) NOT NULL,
    expected_content_hash character varying(64) NOT NULL,
    expected_size_bytes bigint NOT NULL,
    storage_key text NOT NULL,
    staging_key text,
    status character varying(16) NOT NULL,
    created_by uuid,
    code_bundle_id uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    uploaded_at timestamp with time zone,
    finalized_at timestamp with time zone,
    abandoned_at timestamp with time zone,
    promotion_claim_id uuid,
    promotion_claim_expires_at timestamp with time zone,
    CONSTRAINT ck_code_bundle_uploads_status CHECK (((status)::text = ANY ((ARRAY['pending'::character varying, 'promoting'::character varying, 'finalized'::character varying, 'abandoning'::character varying, 'abandoned'::character varying])::text[])))
);


--
-- Name: code_bundles; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.code_bundles (
    id uuid NOT NULL,
    lab_id uuid NOT NULL,
    repo_url character varying(512) NOT NULL,
    commit_sha character varying(40) NOT NULL,
    storage_key text NOT NULL,
    content_hash character varying(64) NOT NULL,
    size_bytes bigint NOT NULL,
    created_by uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    gc_claim_id uuid,
    gc_claim_expires_at timestamp with time zone
);


--
-- Name: compiled_execution_plans; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.compiled_execution_plans (
    id uuid NOT NULL,
    run_id uuid NOT NULL,
    workflow_key character varying(512) NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: compute_endpoint_backend_reconciliation_queue; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.compute_endpoint_backend_reconciliation_queue (
    id uuid NOT NULL,
    compute_endpoint_id uuid NOT NULL,
    compute_endpoint_backend_id uuid NOT NULL,
    connection_generation bigint NOT NULL,
    reason text NOT NULL,
    contact_lost_at timestamp with time zone NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    completed_at timestamp with time zone,
    last_error text,
    attempt_count integer DEFAULT 0 NOT NULL
);


--
-- Name: compute_endpoint_backends; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.compute_endpoint_backends (
    id uuid NOT NULL,
    compute_endpoint_id uuid NOT NULL,
    backend character varying(64) NOT NULL,
    status character varying(50) DEFAULT 'connected'::character varying NOT NULL,
    lane_limit integer,
    runner_capabilities jsonb,
    runner_capabilities_connection_generation bigint,
    last_heartbeat_at timestamp with time zone,
    disconnected_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_compute_endpoint_backends_capabilities CHECK (((runner_capabilities IS NULL) = (runner_capabilities_connection_generation IS NULL))),
    CONSTRAINT ck_compute_endpoint_backends_capabilities_generation CHECK (((runner_capabilities_connection_generation IS NULL) OR (runner_capabilities_connection_generation > 0))),
    CONSTRAINT ck_compute_endpoint_backends_capabilities_shape CHECK (((runner_capabilities IS NULL) OR (jsonb_typeof(runner_capabilities) = 'object'::text))),
    CONSTRAINT ck_compute_endpoint_backends_lane_limit CHECK (((lane_limit IS NULL) OR (lane_limit >= 1))),
    CONSTRAINT ck_compute_endpoint_backends_status CHECK (((status)::text = ANY ((ARRAY['connected'::character varying, 'disconnected'::character varying])::text[])))
);


--
-- Name: compute_endpoint_credentials; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.compute_endpoint_credentials (
    id uuid NOT NULL,
    compute_endpoint_id uuid NOT NULL,
    kind character varying(32) NOT NULL,
    token_hash character varying(255) NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    revoked_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    replaced_by_id uuid,
    CONSTRAINT ck_compute_endpoint_credentials_kind CHECK (((kind)::text = ANY ((ARRAY['access'::character varying, 'refresh'::character varying])::text[])))
);


--
-- Name: compute_endpoint_outbound_commands; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.compute_endpoint_outbound_commands (
    id uuid NOT NULL,
    compute_endpoint_id uuid NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    claimed_by_connection_generation bigint,
    claimed_at timestamp with time zone,
    last_error text,
    target_connection_generation bigint NOT NULL,
    payload_proto bytea NOT NULL,
    payload_digest bytea NOT NULL,
    accepted_at timestamp with time zone,
    result_id uuid,
    result_proto bytea,
    completed_at timestamp with time zone,
    CONSTRAINT ck_compute_endpoint_outbound_commands_acceptance CHECK (((completed_at IS NULL) OR (accepted_at IS NOT NULL))),
    CONSTRAINT ck_compute_endpoint_outbound_commands_digest CHECK ((octet_length(payload_digest) = 32)),
    CONSTRAINT ck_compute_endpoint_outbound_commands_generation CHECK ((target_connection_generation > 0)),
    CONSTRAINT ck_compute_endpoint_outbound_commands_result CHECK ((((result_id IS NULL) AND (result_proto IS NULL) AND (completed_at IS NULL)) OR ((result_id IS NOT NULL) AND (result_proto IS NOT NULL) AND (completed_at IS NOT NULL))))
);


--
-- Name: compute_endpoint_repository_mounts; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.compute_endpoint_repository_mounts (
    id uuid NOT NULL,
    compute_endpoint_id uuid NOT NULL,
    workspace_id uuid NOT NULL,
    local_path text NOT NULL,
    canonical_remote_name character varying(255) NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: compute_endpoints; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.compute_endpoints (
    id uuid NOT NULL,
    compute_pool_id uuid NOT NULL,
    compute_identity_id uuid,
    enrolled_by_user_id uuid,
    kind character varying(32) NOT NULL,
    machine_id character varying(255) NOT NULL,
    endpoint_instance_id uuid NOT NULL,
    launch_id uuid NOT NULL,
    name character varying(255) NOT NULL,
    status character varying(50) NOT NULL,
    worker_limit integer,
    telemetry_json jsonb NOT NULL,
    connected_at timestamp with time zone DEFAULT now(),
    reservation_expires_at timestamp with time zone,
    last_heartbeat_at timestamp with time zone,
    disconnected_at timestamp with time zone,
    revoked_at timestamp with time zone,
    connection_owner_id uuid,
    connection_generation bigint,
    connection_lease_expires_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_compute_endpoints_kind CHECK (((kind)::text = ANY ((ARRAY['daemon'::character varying, 'runner'::character varying])::text[]))),
    CONSTRAINT ck_compute_endpoints_owner CHECK ((((compute_identity_id IS NOT NULL) AND (enrolled_by_user_id IS NULL)) OR ((compute_identity_id IS NULL) AND (enrolled_by_user_id IS NOT NULL)))),
    CONSTRAINT ck_compute_endpoints_status CHECK (((status)::text = ANY ((ARRAY['pending'::character varying, 'connected'::character varying, 'disconnected'::character varying, 'revoked'::character varying])::text[]))),
    CONSTRAINT ck_compute_endpoints_worker_limit CHECK (((worker_limit IS NULL) OR (worker_limit >= 0)))
);


--
-- Name: compute_identities; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.compute_identities (
    id uuid NOT NULL,
    compute_pool_id uuid NOT NULL,
    created_by_user_id uuid,
    owner_user_id uuid NOT NULL,
    name character varying(255) NOT NULL,
    status character varying(32) NOT NULL,
    daemon_enabled boolean NOT NULL,
    allowed_backends jsonb NOT NULL,
    metadata jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    revoked_at timestamp with time zone,
    CONSTRAINT ck_compute_identities_status CHECK (((status)::text = ANY ((ARRAY['active'::character varying, 'revoked'::character varying])::text[])))
);


--
-- Name: compute_identity_tokens; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.compute_identity_tokens (
    id uuid NOT NULL,
    compute_identity_id uuid NOT NULL,
    token_hash character varying(255) NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    last_used_at timestamp with time zone,
    revoked_at timestamp with time zone
);


--
-- Name: compute_pools; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.compute_pools (
    id uuid NOT NULL,
    lab_id uuid NOT NULL,
    scope character varying(32) NOT NULL,
    owner_user_id uuid,
    name character varying(255) NOT NULL,
    metadata jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    retired_at timestamp with time zone,
    CONSTRAINT ck_compute_pools_owner CHECK (((((scope)::text = 'personal'::text) AND (owner_user_id IS NOT NULL)) OR (((scope)::text = 'lab'::text) AND (owner_user_id IS NULL)))),
    CONSTRAINT ck_compute_pools_scope CHECK (((scope)::text = ANY (ARRAY['personal'::text, 'lab'::text])))
);


--
-- Name: context_materialization_bindings; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.context_materialization_bindings (
    id uuid NOT NULL,
    authoring_context_id uuid NOT NULL,
    compute_endpoint_id uuid NOT NULL,
    workspace_id uuid NOT NULL,
    binding_kind character varying(32) NOT NULL,
    binding_state character varying(32) NOT NULL,
    materialized_path character varying(1024) NOT NULL,
    bound_at timestamp with time zone DEFAULT now() NOT NULL,
    released_at timestamp with time zone,
    CONSTRAINT ck_context_materialization_bindings_kind CHECK (((binding_kind)::text = ANY (ARRAY['repository_root'::text, 'managed_worktree'::text]))),
    CONSTRAINT ck_context_materialization_bindings_path CHECK (((char_length((materialized_path)::text) > 0) AND ((materialized_path)::text !~ '^[[:space:]]|[[:space:]]$'::text))),
    CONSTRAINT ck_context_materialization_bindings_release CHECK ((((binding_state)::text = 'released'::text) = (released_at IS NOT NULL))),
    CONSTRAINT ck_context_materialization_bindings_state CHECK (((binding_state)::text = ANY (ARRAY['active'::text, 'released'::text])))
);


--
-- Name: context_materialization_observations; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.context_materialization_observations (
    materialization_binding_id uuid NOT NULL,
    authoring_context_id uuid NOT NULL,
    connection_generation bigint,
    observed_head_sha character varying(40),
    observed_is_dirty boolean NOT NULL,
    observation_confidence character varying(16) DEFAULT 'exact'::character varying NOT NULL,
    last_discovered_sha character varying(40),
    last_seen_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_context_materialization_observations_confidence CHECK (((observation_confidence)::text = ANY (ARRAY['exact'::text, 'uncertain'::text]))),
    CONSTRAINT ck_context_materialization_observations_generation CHECK (((connection_generation IS NULL) OR (connection_generation > 0)))
);


--
-- Name: core_control_idempotency_keys; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.core_control_idempotency_keys (
    request_id character varying(255) NOT NULL,
    command_kind character varying(100) NOT NULL,
    command_scope character varying(512) NOT NULL,
    lab_id uuid,
    principal_user_id uuid,
    principal_credential_id uuid,
    action_principal_fingerprint character varying(64),
    request_digest character varying(64),
    run_id uuid,
    result jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_core_control_idempotency_keys_launch_identity CHECK ((((command_kind)::text <> 'launch_run'::text) OR ((lab_id IS NOT NULL) AND (principal_user_id IS NOT NULL) AND ((request_digest)::text ~ '^[0-9a-f]{64}$'::text)))),
    CONSTRAINT ck_core_control_idempotency_keys_principal CHECK (((num_nonnulls(principal_user_id, principal_credential_id, action_principal_fingerprint) <= 1) AND ((action_principal_fingerprint IS NULL) OR ((action_principal_fingerprint)::text ~ '^[0-9a-f]{64}$'::text))))
);


--
-- Name: credentials; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.credentials (
    id uuid NOT NULL,
    lab_id uuid NOT NULL,
    name character varying(255) NOT NULL,
    is_active boolean NOT NULL,
    description text,
    encrypted_value text NOT NULL,
    last_accessed_at timestamp with time zone,
    created_by uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: events; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.events (
    id bigint NOT NULL,
    run_id uuid NOT NULL,
    run_sequence bigint NOT NULL,
    delivery_sequence bigint,
    execution_attempt_id uuid,
    node_id text,
    event_type character varying(50) NOT NULL,
    event_name character varying(255),
    payload jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_events_delivery_sequence CHECK (((delivery_sequence IS NULL) OR (delivery_sequence >= 1))),
    CONSTRAINT ck_events_metric_attempt CHECK ((((event_type)::text <> 'metric'::text) OR (execution_attempt_id IS NOT NULL))),
    CONSTRAINT ck_events_run_sequence CHECK ((run_sequence >= 1))
);


--
-- Name: events_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.events_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: events_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.events_id_seq OWNED BY public.events.id;


--
-- Name: execution_attempts; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.execution_attempts (
    id uuid NOT NULL,
    execution_plan_id uuid NOT NULL,
    run_id uuid NOT NULL,
    node_id text NOT NULL,
    parent_node_id text,
    parent_attempt_id uuid,
    runtime_call_id uuid,
    attempt_number integer NOT NULL,
    status character varying(50) NOT NULL,
    resolution character varying(20) NOT NULL,
    materialized_node jsonb,
    dispatch_id character varying(255),
    dispatch_token character varying(255),
    claimed_connection_generation bigint,
    execution_backend character varying(64) NOT NULL,
    compute_endpoint_id uuid,
    workspace_id uuid,
    compute_pool_id uuid,
    compute_endpoint_backend_id uuid,
    effective_cache_key character varying(255),
    input_artifact_ids jsonb,
    node_config jsonb,
    node_inputs jsonb,
    node_environment jsonb,
    code_bundle_ref jsonb,
    backend_handle jsonb,
    resource_allocation jsonb,
    placement_backends jsonb,
    enqueued_at timestamp with time zone,
    queue_expires_at timestamp with time zone,
    queue_timeout_s integer NOT NULL,
    priority integer NOT NULL,
    claimed_at timestamp with time zone,
    lease_expires_at timestamp with time zone,
    system_retry_count integer NOT NULL,
    system_retry_limit integer NOT NULL,
    block_retry_count integer DEFAULT 0 NOT NULL CHECK (block_retry_count BETWEEN 0 AND 100),
    block_retry_limit integer DEFAULT 0 NOT NULL CHECK (block_retry_limit BETWEEN 0 AND 100),
    max_execution_s integer,
    runner_reconnect_grace_s integer NOT NULL,
    unschedulable_timeout_s integer,
    placement_failures jsonb NOT NULL,
    pending_expansion jsonb,
    expansion_state jsonb,
    error_message text,
    kill_requested_at timestamp with time zone,
    kill_error text,
    started_at timestamp with time zone,
    completed_at timestamp with time zone,
    last_observed_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now(),
    CONSTRAINT execution_attempts_pending_expansion_check CHECK (((pending_expansion IS NULL) OR ((jsonb_typeof(pending_expansion) = 'object'::text) AND ((pending_expansion ->> 'kind'::text) = 'expansion'::text))))
);


--
-- Name: execution_output_preparations; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.execution_output_preparations (
    id uuid NOT NULL,
    execution_attempt_id uuid NOT NULL,
    dispatch_id character varying(255) NOT NULL,
    output_name text NOT NULL,
    output_kind character varying(16) NOT NULL,
    expected_content_hash character varying(64) NOT NULL,
    expected_size_bytes bigint NOT NULL,
    mime_type character varying(255),
    codec character varying(255),
    source_artifact_id uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_execution_output_preparations_dispatch CHECK (length(btrim(dispatch_id)) > 0 AND dispatch_id = btrim(dispatch_id)),
    CONSTRAINT ck_execution_output_preparations_hash CHECK (((expected_content_hash)::text ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT ck_execution_output_preparations_kind CHECK (((output_kind)::text = ANY (ARRAY['value'::text, 'artifact'::text]))),
    CONSTRAINT ck_execution_output_preparations_name CHECK (((char_length((output_name)::text) > 0) AND ((output_name)::text !~ '^[[:space:]]|[[:space:]]$'::text))),
    CONSTRAINT ck_execution_output_preparations_size CHECK ((expected_size_bytes >= 0)),
    CONSTRAINT ck_execution_output_preparations_source CHECK (((source_artifact_id IS NULL) OR ((output_kind)::text = 'value'::text)))
);


--
-- Name: execution_outputs; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.execution_outputs (
    id uuid NOT NULL,
    owner_kind character varying(20) NOT NULL,
    execution_attempt_id uuid,
    lab_id uuid NOT NULL,
    run_id uuid NOT NULL,
    node_id text NOT NULL,
    output_name character varying(255) NOT NULL,
    resolution_origin character varying(20) NOT NULL,
    effective_cache_key character varying(255),
    output_generation_id uuid NOT NULL,
    value jsonb NOT NULL,
    name character varying(255),
    tags jsonb NOT NULL,
    output_metadata jsonb NOT NULL,
    source_execution_output_id uuid,
    code_sha character varying(255),
    deleted_at timestamp with time zone,
    deleted_reason character varying(64),
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT execution_outputs_owner_check CHECK (((((owner_kind)::text = 'attempt'::text) AND (execution_attempt_id IS NOT NULL)) OR (((owner_kind)::text = 'run'::text) AND (execution_attempt_id IS NULL) AND ((node_id)::text = '__workflow__'::text))))
);


--
-- Name: experiments; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.experiments (
    id uuid NOT NULL,
    lab_id uuid NOT NULL,
    parent_experiment_id uuid,
    name character varying(255) NOT NULL,
    description text,
    status character varying(50) NOT NULL,
    plan jsonb NOT NULL,
    created_by uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone
);


--
-- Name: gate_firing_actions; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.gate_firing_actions (
    gate_firing_id uuid NOT NULL,
    action_index integer NOT NULL,
    action character varying(50) NOT NULL,
    status character varying(32) NOT NULL,
    result jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    webhook_claim_token uuid,
    webhook_lease_until timestamptz,
    CONSTRAINT ck_gate_webhook_claim CHECK (
        (webhook_claim_token IS NULL AND webhook_lease_until IS NULL) OR
        (webhook_claim_token IS NOT NULL AND webhook_lease_until IS NOT NULL AND action = 'webhook' AND status = 'pending')
    ),
    CONSTRAINT ck_gate_firing_actions_action CHECK (((action)::text = ANY (ARRAY['start'::text, 'resume'::text, 'pause'::text, 'hold'::text, 'kill'::text, 'wake'::text, 'webhook'::text]))),
    CONSTRAINT ck_gate_firing_actions_action_index CHECK ((action_index >= 0)),
    CONSTRAINT ck_gate_firing_actions_result CHECK ((jsonb_typeof(result) = 'object'::text)),
    CONSTRAINT ck_gate_firing_actions_status CHECK (((status)::text = ANY (ARRAY['pending'::text, 'succeeded'::text, 'skipped'::text, 'failed'::text])))
);

CREATE INDEX gate_firing_actions_pending_webhook_idx ON public.gate_firing_actions
    (webhook_lease_until NULLS FIRST, gate_firing_id, action_index)
    WHERE action = 'webhook' AND status = 'pending';


--
-- Name: gate_firings; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.gate_firings (
    id uuid NOT NULL,
    gate_id uuid NOT NULL,
    trigger_event_id bigint NOT NULL,
    trigger_run_sequence bigint NOT NULL,
    budget_before bigint,
    budget_after bigint,
    fired_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_gate_firings_budget CHECK ((((budget_before IS NULL) AND (budget_after IS NULL)) OR ((budget_before > 0) AND (budget_after = (budget_before - 1))))),
    CONSTRAINT ck_gate_firings_trigger_run_sequence CHECK ((trigger_run_sequence >= 1))
);


--
-- Name: gate_wake_targets; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.gate_wake_targets (
    gate_id uuid NOT NULL,
    action_index integer NOT NULL,
    mode character varying(16) NOT NULL,
    transcript_id uuid,
    target_resolved boolean NOT NULL,
    model_route_id uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_gate_wake_targets_action_index CHECK ((action_index >= 0)),
    CONSTRAINT ck_gate_wake_targets_mode CHECK (((mode)::text = ANY (ARRAY['exact'::text, 'new_once'::text, 'new_each'::text]))),
    CONSTRAINT ck_gate_wake_targets_shape CHECK (((((mode)::text = 'exact'::text) AND target_resolved AND (model_route_id IS NULL)) OR (((mode)::text = 'new_once'::text) AND (target_resolved OR (transcript_id IS NULL))) OR (((mode)::text = 'new_each'::text) AND (NOT target_resolved) AND (transcript_id IS NULL))))
);


--
-- Name: gates; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.gates (
    id uuid NOT NULL,
    run_id uuid NOT NULL,
    created_by uuid,
    name character varying(255) NOT NULL,
    description text,
    source character varying(32) NOT NULL,
    predicate jsonb NOT NULL,
    actions jsonb NOT NULL,
    input_schema jsonb,
    budget bigint,
    active_from_sequence bigint NOT NULL,
    retired_from_sequence bigint,
    retired_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_gates_actions CHECK (((jsonb_typeof(actions) = 'array'::text) AND (jsonb_array_length(actions) > 0))),
    CONSTRAINT ck_gates_active_from_sequence CHECK ((active_from_sequence >= 1)),
    CONSTRAINT ck_gates_budget CHECK (((budget IS NULL) OR (budget >= 0))),
    CONSTRAINT ck_gates_input_schema CHECK (((input_schema IS NULL) OR (jsonb_typeof(input_schema) = 'object'::text))),
    CONSTRAINT ck_gates_predicate CHECK ((jsonb_typeof(predicate) = 'object'::text)),
    CONSTRAINT ck_gates_retirement CHECK ((((retired_from_sequence IS NULL) AND (retired_at IS NULL)) OR ((retired_from_sequence > active_from_sequence) AND (retired_at IS NOT NULL)))),
    CONSTRAINT ck_gates_source CHECK (((source)::text = ANY (ARRAY['profile'::text, 'runtime'::text])))
);


--
-- Name: identity_links; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.identity_links (
    id uuid NOT NULL,
    user_id uuid NOT NULL,
    provider_id character varying(50) NOT NULL,
    issuer character varying(255) NOT NULL,
    subject character varying(255) NOT NULL,
    email character varying(255),
    email_verified boolean NOT NULL,
    display_name character varying(255),
    raw_claims jsonb,
    last_login_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone
);


--
-- Name: image_builds; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.image_builds (
    id uuid NOT NULL,
    lab_id uuid NOT NULL,
    repo_url character varying(512) NOT NULL,
    commit_sha character varying(40),
    is_dirty boolean DEFAULT false NOT NULL,
    image_spec_hash character varying(64) NOT NULL,
    fingerprint_mode character varying(32) NOT NULL,
    image_fingerprint character varying(64) NOT NULL,
    platform character varying(64) NOT NULL,
    image_spec jsonb NOT NULL,
    image_uri text,
    status character varying(32) NOT NULL,
    created_by uuid,
    mutation_claim_id uuid,
    mutation_claim_token uuid,
    image_digest character varying(71),
    log_summary text,
    error_message text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    started_at timestamp with time zone,
    completed_at timestamp with time zone,
    CONSTRAINT ck_image_builds_digest CHECK (image_digest IS NULL OR (image_uri IS NOT NULL AND image_digest ~ '^sha256:[0-9a-f]{64}$')),
    CONSTRAINT ck_image_builds_completed_result CHECK (status <> 'succeeded' OR image_digest IS NOT NULL)
);


--
-- Name: image_versions; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.image_versions (
    id uuid NOT NULL,
    lab_id uuid NOT NULL,
    repo_url character varying(512) NOT NULL,
    commit_sha character varying(40),
    is_dirty boolean DEFAULT false NOT NULL,
    image_spec_hash character varying(64) NOT NULL,
    fingerprint_mode character varying(32) NOT NULL,
    image_fingerprint character varying(64) NOT NULL,
    platform character varying(64) NOT NULL,
    image_spec jsonb NOT NULL,
    image_uri text NOT NULL,
    image_digest character varying(71) NOT NULL,
    created_by uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_image_versions_digest CHECK (((image_digest)::text ~ '^sha256:[0-9a-f]{64}$'::text))
);


--
-- Name: inference_catalog_settings; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.inference_catalog_settings (
    singleton boolean DEFAULT true NOT NULL,
    default_model_route_id uuid,
    manifest_digest character varying(64),
    reconciled_at timestamp with time zone,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_inference_catalog_settings_reconciliation CHECK ((((default_model_route_id IS NULL) AND (manifest_digest IS NULL) AND (reconciled_at IS NULL)) OR ((manifest_digest IS NOT NULL) AND (reconciled_at IS NOT NULL)))),
    CONSTRAINT ck_inference_catalog_settings_manifest_digest CHECK (((manifest_digest IS NULL) OR ((manifest_digest)::text ~ '^[0-9a-f]{64}$'::text))),
    CONSTRAINT ck_inference_catalog_settings_singleton CHECK (singleton)
);


--
-- Name: inference_connections; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.inference_connections (
    id uuid NOT NULL,
    scope character varying(16) NOT NULL,
    team_id uuid,
    lab_id uuid,
    name character varying(255) NOT NULL,
    endpoint_url text NOT NULL,
    auth_mode character varying(32) NOT NULL,
    auth_header_name character varying(255),
    secret_source character varying(32) NOT NULL,
    encrypted_credential text,
    secret_env_var character varying(255),
    is_active boolean NOT NULL,
    bootstrap_key character varying(255),
    created_by uuid,
    last_used_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_inference_connections_auth_header CHECK (((((auth_mode)::text = 'api_key_header'::text) AND (auth_header_name IS NOT NULL) AND (char_length(btrim((auth_header_name)::text)) > 0)) OR (((auth_mode)::text <> 'api_key_header'::text) AND (auth_header_name IS NULL)))),
    CONSTRAINT ck_inference_connections_auth_mode CHECK (((auth_mode)::text = ANY ((ARRAY['none'::character varying, 'bearer'::character varying, 'api_key_header'::character varying])::text[]))),
    CONSTRAINT ck_inference_connections_endpoint CHECK (((char_length(endpoint_url) > 0) AND (endpoint_url !~ '^[[:space:]]|[[:space:]]$'::text))),
    CONSTRAINT ck_inference_connections_name CHECK ((char_length(btrim((name)::text)) > 0)),
    CONSTRAINT ck_inference_connections_scope CHECK ((scope = 'installation' AND team_id IS NULL AND lab_id IS NULL AND bootstrap_key IS NOT NULL)
        OR (scope = 'team' AND team_id IS NOT NULL AND lab_id IS NULL AND bootstrap_key IS NULL)
        OR (scope = 'lab' AND lab_id IS NOT NULL AND team_id IS NULL AND bootstrap_key IS NULL)),
    CONSTRAINT ck_inference_connections_secret_source CHECK (((((secret_source)::text = 'environment'::text) AND (secret_env_var IS NOT NULL) AND (encrypted_credential IS NULL) AND ((auth_mode)::text = ANY ((ARRAY['bearer'::character varying, 'api_key_header'::character varying])::text[]))) OR (((secret_source)::text = 'encrypted'::text) AND (encrypted_credential IS NOT NULL) AND (secret_env_var IS NULL) AND ((auth_mode)::text = ANY ((ARRAY['bearer'::character varying, 'api_key_header'::character varying])::text[]))) OR (((secret_source)::text = 'none'::text) AND (encrypted_credential IS NULL) AND (secret_env_var IS NULL) AND ((auth_mode)::text = 'none'::text)) OR (((secret_source)::text = 'unavailable'::text) AND (encrypted_credential IS NULL) AND (secret_env_var IS NULL) AND (is_active = false))))
);


--
-- Name: interactive_connection_leases; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.interactive_connection_leases (
    lease_id uuid NOT NULL,
    team_id uuid NOT NULL,
    user_id uuid NOT NULL,
    surface text NOT NULL,
    resource_key text NOT NULL,
    owner_process_id uuid NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: lab_members; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.lab_members (
    id uuid NOT NULL,
    lab_id uuid NOT NULL,
    user_id uuid NOT NULL,
    role character varying(50) NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_lab_members_role CHECK (((role)::text = ANY ((ARRAY['editor'::character varying, 'viewer'::character varying])::text[])))
);


--
-- Name: lab_run_number_allocators; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.lab_run_number_allocators (
    lab_id uuid NOT NULL,
    next_run_number integer DEFAULT 1 NOT NULL,
    CONSTRAINT ck_lab_run_number_allocators_next CHECK ((next_run_number >= 1))
);


--
-- Name: labs; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.labs (
    id uuid NOT NULL,
    creator_id uuid NOT NULL,
    team_id uuid NOT NULL,
    name character varying(255) NOT NULL,
    slug character varying(255) NOT NULL,
    description text,
    default_branch character varying(255) NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone
);


--
-- Name: live_discovery_payloads; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.live_discovery_payloads (
    materialization_binding_id uuid NOT NULL,
    authoring_context_id uuid NOT NULL,
    compute_endpoint_id uuid NOT NULL,
    connection_generation bigint NOT NULL,
    observed_head_sha character varying(40),
    observed_is_dirty boolean NOT NULL,
    payload jsonb NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_live_discovery_payloads_generation CHECK ((connection_generation > 0))
);


--
-- Name: live_event_transport; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.live_event_transport (
    sequence_id bigint NOT NULL,
    origin_id uuid NOT NULL,
    topic character varying(100) NOT NULL,
    event_key uuid NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: live_event_transport_sequence_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.live_event_transport_sequence_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: live_event_transport_sequence_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.live_event_transport_sequence_id_seq OWNED BY public.live_event_transport.sequence_id;


--
-- Name: login_sessions; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.login_sessions (
    id uuid NOT NULL,
    status public.loginsessionstatus NOT NULL,
    user_id uuid,
    access_token text,
    refresh_token text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    expires_at timestamp with time zone NOT NULL
);


--
-- Name: managed_artifact_blobs; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.managed_artifact_blobs (
    id uuid NOT NULL,
    lab_id uuid NOT NULL,
    content_hash character varying(64) NOT NULL,
    size_bytes bigint NOT NULL,
    ref_count integer NOT NULL,
    gc_pending_at timestamp with time zone,
    gc_claim_id uuid,
    gc_claim_expires_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: managed_storage_deletions; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.managed_storage_deletions (
    id uuid NOT NULL,
    team_id uuid NOT NULL,
    lab_id uuid NOT NULL,
    store_role character varying(32) NOT NULL,
    object_key text NOT NULL,
    accounted_bytes bigint NOT NULL,
    not_before timestamp with time zone NOT NULL,
    claim_id uuid,
    claim_expires_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_managed_storage_deletions_accounted_bytes CHECK ((accounted_bytes >= 0)),
    CONSTRAINT ck_managed_storage_deletions_claim CHECK (((claim_id IS NULL) = (claim_expires_at IS NULL))),
    CONSTRAINT ck_managed_storage_deletions_object_key CHECK ((length(object_key) > 0)),
    CONSTRAINT ck_managed_storage_deletions_store_role CHECK (((store_role)::text = ANY (ARRAY['managed_artifact'::text, 'code_bundle'::text, 'inspector_bundle'::text])))
);


--
-- Name: model_route_pricing; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.model_route_pricing (
    id uuid NOT NULL,
    model_route_id uuid NOT NULL,
    input_rate_per_m numeric(10,6) NOT NULL,
    output_rate_per_m numeric(10,6) NOT NULL,
    cache_read_rate_per_m numeric(10,6) DEFAULT 0 NOT NULL,
    cache_write_rate_per_m numeric(10,6) DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_model_route_pricing_nonnegative CHECK (((input_rate_per_m >= (0)::numeric) AND (output_rate_per_m >= (0)::numeric) AND (cache_read_rate_per_m >= (0)::numeric) AND (cache_write_rate_per_m >= (0)::numeric)))
);


--
-- Name: model_routes; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.model_routes (
    thinking_options jsonb NOT NULL DEFAULT '[]' CHECK (jsonb_typeof(thinking_options) = 'array'),
    id uuid NOT NULL,
    model_id uuid NOT NULL,
    inference_connection_id uuid NOT NULL,
    adapter character varying(64) NOT NULL,
    is_active boolean NOT NULL,
    sort_order integer NOT NULL,
    bootstrap_key character varying(255),
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_model_routes_adapter CHECK (((adapter)::text = ANY ((ARRAY['anthropic_messages'::character varying, 'openai_responses'::character varying, 'openai_chat_completions'::character varying])::text[])))
);


--
-- Name: models; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.models (
    id uuid NOT NULL,
    scope character varying(16) NOT NULL,
    team_id uuid,
    lab_id uuid,
    model_key character varying(255) NOT NULL,
    name character varying(255) NOT NULL,
    label character varying(255) NOT NULL,
    description text,
    context_window_tokens bigint NOT NULL,
    auto_compact_input_tokens bigint NOT NULL,
    provenance character varying(32) NOT NULL,
    origin_lab_id uuid,
    origin_run_id uuid,
    is_active boolean NOT NULL,
    is_manifest_present boolean DEFAULT true NOT NULL,
    sort_order integer NOT NULL,
    bootstrap_key character varying(255),
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_models_key CHECK (((char_length((model_key)::text) > 0) AND ((model_key)::text !~ '^[[:space:]]|[[:space:]]$'::text))),
    CONSTRAINT ck_models_label CHECK ((char_length(btrim((label)::text)) > 0)),
    CONSTRAINT ck_models_context_policy CHECK (((context_window_tokens > 0) AND (auto_compact_input_tokens > 0) AND (auto_compact_input_tokens < context_window_tokens))),
    CONSTRAINT ck_models_manifest_presence CHECK ((((scope)::text = 'installation'::text) OR is_manifest_present)),
    CONSTRAINT ck_models_provenance CHECK ((char_length(btrim((provenance)::text)) > 0)),
    CONSTRAINT ck_models_scope CHECK ((scope = 'installation' AND team_id IS NULL AND lab_id IS NULL AND bootstrap_key IS NOT NULL)
        OR (scope = 'team' AND team_id IS NOT NULL AND lab_id IS NULL AND bootstrap_key IS NULL)
        OR (scope = 'lab' AND lab_id IS NOT NULL AND team_id IS NULL AND bootstrap_key IS NULL))
);


--
-- Name: overlay_inspectors; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.overlay_inspectors (
    id uuid NOT NULL,
    created_by uuid,
    package_name character varying(255) NOT NULL,
    source_id character varying(255) NOT NULL,
    source_kind character varying(32) NOT NULL,
    workspace_id uuid NOT NULL,
    attachment_id uuid NOT NULL,
    inputs jsonb NOT NULL,
    display_name character varying(255),
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone,
    recent_diagnostics jsonb DEFAULT '[]'::jsonb NOT NULL,
    CONSTRAINT ck_overlay_inspectors_recent_diagnostics CHECK (
        jsonb_typeof(recent_diagnostics) = 'array'
        AND jsonb_array_length(recent_diagnostics) <= 20
        AND octet_length(recent_diagnostics::text) <= 65536
    ),
    CONSTRAINT ck_overlay_inspectors_source_kind CHECK (((source_kind)::text = 'attachment'::text))
);


--
-- Name: provider_connection_secret_versions; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.provider_connection_secret_versions (
    id uuid NOT NULL,
    provider_connection_id uuid NOT NULL,
    encrypted_value text,
    is_active boolean NOT NULL,
    created_by uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    revoked_at timestamp with time zone
);


--
-- Name: provider_connections; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.provider_connections (
    id uuid NOT NULL,
    lab_id uuid NOT NULL,
    name character varying(255) NOT NULL,
    provider_type character varying(32) NOT NULL,
    is_active boolean NOT NULL,
    description text,
    config_json jsonb,
    active_secret_version_id uuid,
    created_by uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: published_branch_heads; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.published_branch_heads (
    id uuid NOT NULL,
    lab_id uuid NOT NULL,
    repo_id character varying(512) NOT NULL,
    branch_name character varying(255) NOT NULL,
    commit_sha character varying(40) NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: published_snapshots; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.published_snapshots (
    id uuid NOT NULL,
    lab_id uuid NOT NULL,
    repo_id character varying(512) NOT NULL,
    commit_sha character varying(40) NOT NULL,
    manifest jsonb NOT NULL,
    discovery_payload jsonb NOT NULL,
    sdk_versions jsonb DEFAULT '{}'::jsonb NOT NULL,
    scan_errors jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: refresh_tokens; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.refresh_tokens (
    id uuid NOT NULL,
    user_id uuid NOT NULL,
    token_hash character varying(255) NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    revoked_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    replaced_by_id uuid
);


--
-- Name: run_event_delivery_state; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.run_event_delivery_state (
    singleton smallint DEFAULT 1 NOT NULL,
    assigned_sequence bigint DEFAULT 0 NOT NULL,
    CONSTRAINT ck_run_event_delivery_state_sequence CHECK ((assigned_sequence >= 0)),
    CONSTRAINT ck_run_event_delivery_state_singleton CHECK ((singleton = 1))
);


--
-- Name: run_event_heads; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.run_event_heads (
    run_id uuid NOT NULL,
    available_sequence bigint DEFAULT 0 NOT NULL,
    retained_from_sequence bigint DEFAULT 1 NOT NULL,
    policy_pending boolean DEFAULT false NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_run_event_heads_retention CHECK (((retained_from_sequence >= 1) AND (retained_from_sequence <= (available_sequence + 1)))),
    CONSTRAINT ck_run_event_heads_sequences CHECK ((available_sequence >= 0))
);


--
-- Name: run_input_lineage; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.run_input_lineage (
    run_id uuid NOT NULL,
    input_path text NOT NULL,
    source_execution_output_id uuid,
    artifact_id uuid,
    upload_id uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_run_input_lineage_input_path CHECK (((char_length(input_path) > 0) AND (input_path !~ '^[[:space:]]|[[:space:]]$'::text))),
    CONSTRAINT ck_run_input_lineage_owner CHECK ((num_nonnulls(source_execution_output_id, artifact_id, upload_id) = 1))
);


--
-- Name: run_policy_state; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.run_policy_state (
    run_id uuid NOT NULL,
    applied_sequence bigint DEFAULT 0 NOT NULL,
    retry_count integer DEFAULT 0 NOT NULL,
    retry_after timestamp with time zone,
    last_error text,
    last_error_at timestamp with time zone,
    last_applied_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_run_policy_state_retry_count CHECK ((retry_count >= 0)),
    CONSTRAINT ck_run_policy_state_sequence CHECK ((applied_sequence >= 0))
);


--
-- Name: run_preparations; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.run_preparations (
    run_id uuid NOT NULL,
    launch_request_id character varying(255) NOT NULL,
    request_digest character varying(64) NOT NULL,
    root_selection_fence jsonb,
    preparation_snapshot jsonb NOT NULL,
    phase character varying(32) DEFAULT 'reserved'::character varying NOT NULL,
    fence_token uuid,
    fence_generation bigint DEFAULT 0 NOT NULL,
    lease_expires_at timestamp with time zone,
    commit_sha character varying(255),
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_run_preparations_commit_sha CHECK (((commit_sha IS NULL) OR ((char_length((commit_sha)::text) > 0) AND ((commit_sha)::text !~ '^[[:space:]]|[[:space:]]$'::text)))),
    CONSTRAINT ck_run_preparations_digest CHECK (((request_digest)::text ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT ck_run_preparations_fence_generation CHECK ((fence_generation >= 0)),
    CONSTRAINT ck_run_preparations_owner CHECK (((fence_token IS NULL) = (lease_expires_at IS NULL))),
    CONSTRAINT ck_run_preparations_phase CHECK (((phase)::text = ANY ((ARRAY['reserved'::character varying, 'committing'::character varying, 'publishing'::character varying, 'finalizing'::character varying, 'completed'::character varying, 'failed'::character varying])::text[]))),
    CONSTRAINT ck_run_preparations_selection_fence CHECK (((root_selection_fence IS NULL) OR (jsonb_typeof(root_selection_fence) = 'object'::text))),
    CONSTRAINT ck_run_preparations_snapshot CHECK ((jsonb_typeof(preparation_snapshot) = 'object'::text)),
    CONSTRAINT ck_run_preparations_terminal_owner CHECK ((((phase)::text <> ALL ((ARRAY['completed'::character varying, 'failed'::character varying])::text[])) OR (fence_token IS NULL)))
);


--
-- Name: run_profiles; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.run_profiles (
    id uuid NOT NULL,
    lab_id uuid NOT NULL,
    name character varying(255) NOT NULL,
    document jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: run_wake_transcript_seeds; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.run_wake_transcript_seeds (
    run_id uuid NOT NULL,
    principal_user_id uuid NOT NULL,
    controller_run_id uuid,
    controller_node_id text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_run_wake_transcript_seeds_controller_provenance CHECK ((((controller_run_id IS NULL) = (controller_node_id IS NULL)) AND ((controller_node_id IS NULL) OR (length(btrim((controller_node_id)::text)) > 0))))
);


--
-- Name: runs; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.runs (
    id uuid NOT NULL,
    lab_id uuid NOT NULL,
    experiment_id uuid NOT NULL,
    principal_user_id uuid,
    parent_run_id uuid,
    parent_node_id text,
    parent_execution_attempt_id uuid,
    launch_source jsonb NOT NULL,
    launch_session_id uuid,
    launch_transcript_id uuid,
    name character varying(255),
    run_number integer NOT NULL,
    workflow_key character varying(512) NOT NULL,
    status character varying(50) NOT NULL,
    started_at timestamp with time zone,
    completed_at timestamp with time zone,
    failure jsonb,
    held_nodes jsonb,
    pause_gate jsonb,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_runs_launch_source CHECK (((jsonb_typeof(launch_source) = 'object'::text) AND ((launch_source ->> 'kind'::text) = ANY (ARRAY['published_ref'::text, 'attachment'::text])))),
    CONSTRAINT ck_runs_launch_transcript_session CHECK (((launch_transcript_id IS NULL) OR (launch_session_id IS NOT NULL))),
    CONSTRAINT ck_runs_failure_lifecycle CHECK ((((status)::text = ANY (ARRAY['failed'::text, 'killed'::text])) = (failure IS NOT NULL))),
    CONSTRAINT ck_runs_failure_shape CHECK (
            failure IS NULL OR (
                jsonb_typeof(failure) = 'object'
                AND failure ?& ARRAY['kind', 'code', 'message', 'retryable', 'certainty']::text[]
                AND jsonb_typeof(failure -> 'kind') = 'string'
                AND jsonb_typeof(failure -> 'code') = 'string'
                AND jsonb_typeof(failure -> 'message') = 'string'
                AND jsonb_typeof(failure -> 'certainty') = 'string'
                AND failure - ARRAY['kind', 'code', 'message', 'retryable', 'certainty']::text[] = '{}'::jsonb
                AND failure ->> 'kind' IN (
                    'invalid_argument',
                    'unauthenticated',
                    'permission_denied',
                    'not_found',
                    'conflict',
                    'failed_precondition',
                    'resource_exhausted',
                    'unavailable',
                    'internal'
                )
                AND char_length(failure ->> 'code') > 0
                AND failure ->> 'code' = btrim(failure ->> 'code', U&'\0009\000A\000B\000C\000D\0020\0085\00A0\1680\2000\2001\2002\2003\2004\2005\2006\2007\2008\2009\200A\2028\2029\202F\205F\3000')
                AND char_length(failure ->> 'message') > 0
                AND failure ->> 'message' = btrim(failure ->> 'message', U&'\0009\000A\000B\000C\000D\0020\0085\00A0\1680\2000\2001\2002\2003\2004\2005\2006\2007\2008\2009\200A\2028\2029\202F\205F\3000')
                AND jsonb_typeof(failure -> 'retryable') = 'boolean'
                AND failure ->> 'certainty' IN ('known', 'unknown')
            ) IS TRUE
        ),
    CONSTRAINT ck_runs_parent_lineage CHECK ((num_nonnulls(parent_run_id, parent_node_id, parent_execution_attempt_id) = ANY (ARRAY[0, 3]))),
    CONSTRAINT ck_runs_parent_node_id CHECK (((parent_node_id IS NULL) OR ((char_length((parent_node_id)::text) > 0) AND ((parent_node_id)::text !~ '^[[:space:]]|[[:space:]]$'::text)))),
    CONSTRAINT ck_runs_principal_lifecycle CHECK (((principal_user_id IS NOT NULL) OR ((status)::text = ANY ((ARRAY['succeeded'::character varying, 'failed'::character varying, 'killed'::character varying])::text[])))),
    CONSTRAINT ck_runs_run_number CHECK ((run_number >= 1))
);


--
-- Name: runtime_call_input_uploads; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.runtime_call_input_uploads (
    upload_id uuid NOT NULL,
    parent_execution_attempt_id uuid NOT NULL,
    call_key character varying(255) NOT NULL,
    input_name text NOT NULL,
    value_ref jsonb,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    completed_at timestamp with time zone,
    CONSTRAINT ck_runtime_call_input_uploads_call_key CHECK (((char_length((call_key)::text) > 0) AND ((call_key)::text !~ '^[[:space:]]|[[:space:]]$'::text))),
    CONSTRAINT ck_runtime_call_input_uploads_completion CHECK (((value_ref IS NULL) = (completed_at IS NULL))),
    CONSTRAINT ck_runtime_call_input_uploads_input_name CHECK (((char_length((input_name)::text) > 0) AND ((input_name)::text !~ '^[[:space:]]|[[:space:]]$'::text))),
    CONSTRAINT ck_runtime_call_input_uploads_value_ref CHECK (((value_ref IS NULL) OR (jsonb_typeof(value_ref) = 'object'::text)))
);


--
-- Name: runtime_call_inputs; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.runtime_call_inputs (
    runtime_call_id uuid NOT NULL,
    input_name character varying(255) NOT NULL,
    value jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_runtime_call_inputs_name CHECK (((char_length((input_name)::text) > 0) AND ((input_name)::text !~ '^[[:space:]]|[[:space:]]$'::text))),
    CONSTRAINT ck_runtime_call_inputs_value CHECK ((jsonb_typeof(value) = 'object'::text))
);


--
-- Name: runtime_call_outputs; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.runtime_call_outputs (
    runtime_call_id uuid NOT NULL,
    output_name character varying(255) NOT NULL,
    execution_output_id uuid NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_runtime_call_outputs_name CHECK (((char_length((output_name)::text) > 0) AND ((output_name)::text !~ '^[[:space:]]|[[:space:]]$'::text)))
);


--
-- Name: runtime_calls; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.runtime_calls (
    id uuid NOT NULL,
    parent_execution_attempt_id uuid NOT NULL,
    run_id uuid NOT NULL,
    call_key character varying(255) NOT NULL,
    request_hash character varying(64) NOT NULL,
    state character varying(16) NOT NULL,
    source jsonb NOT NULL,
    exact_code_ref jsonb NOT NULL,
    expected_output_names jsonb NOT NULL,
    child_root_node_id text,
    error_kind character varying(64),
    error_message text,
    result_consumed_at timestamp with time zone,
    cancel_requested_at timestamp with time zone,
    version bigint DEFAULT 1 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_runtime_calls_call_key CHECK (((char_length((call_key)::text) > 0) AND ((call_key)::text !~ '^[[:space:]]|[[:space:]]$'::text))),
    CONSTRAINT ck_runtime_calls_error_pair CHECK (((error_kind IS NULL) = (error_message IS NULL))),
    CONSTRAINT ck_runtime_calls_expected_outputs CHECK ((jsonb_typeof(expected_output_names) = 'array'::text)),
    CONSTRAINT ck_runtime_calls_request_hash CHECK (((request_hash)::text ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT ck_runtime_calls_state CHECK (((state)::text = ANY ((ARRAY['pending'::character varying, 'running'::character varying, 'succeeded'::character varying, 'failed'::character varying, 'killed'::character varying])::text[]))),
    CONSTRAINT ck_runtime_calls_version CHECK ((version >= 1))
);


--
-- Name: session_attachment_initialization_intents; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.session_attachment_initialization_intents (
    id uuid NOT NULL,
    command_id uuid NOT NULL,
    claim_token uuid NOT NULL,
    session_id uuid NOT NULL,
    attachment_id uuid NOT NULL,
    user_id uuid NOT NULL,
    authoring_context_id uuid NOT NULL,
    workspace_id uuid NOT NULL,
    selection_version integer NOT NULL,
    authoring_compute_pool_id uuid,
    authoring_pool_version integer NOT NULL,
    target_compute_endpoint_id uuid NOT NULL,
    connection_generation bigint NOT NULL,
    target_repository_mount_path character varying(1024) NOT NULL,
    target_repository_remote_name character varying(255) NOT NULL,
    branch_name character varying(255) NOT NULL,
    head_sha character varying(255) NOT NULL,
    status character varying(32) NOT NULL,
    lease_expires_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    completed_at timestamp with time zone,
    CONSTRAINT ck_attachment_init_intents_authoring_pool_version CHECK ((authoring_pool_version >= 0)),
    CONSTRAINT ck_attachment_init_intents_completion CHECK ((((status)::text = 'dispatching'::text) = (completed_at IS NULL))),
    CONSTRAINT ck_attachment_init_intents_generation CHECK ((connection_generation > 0)),
    CONSTRAINT ck_attachment_init_intents_lease CHECK ((((status)::text = 'dispatching'::text) = (lease_expires_at IS NOT NULL))),
    CONSTRAINT ck_attachment_init_intents_selection_version CHECK ((selection_version >= 1)),
    CONSTRAINT ck_attachment_init_intents_status CHECK (((status)::text = ANY (ARRAY['dispatching'::text, 'succeeded'::text, 'failed'::text, 'expired'::text])))
);


--
-- Name: session_attachment_mutation_claims; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.session_attachment_mutation_claims (
    id uuid NOT NULL,
    session_id uuid,
    attachment_id uuid,
    user_id uuid,
    authoring_context_id uuid NOT NULL,
    claim_token uuid NOT NULL,
    operation_kind character varying(64) NOT NULL,
    reserves_publication boolean DEFAULT false NOT NULL,
    status character varying(32) NOT NULL,
    lease_expires_at timestamp with time zone NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    completed_at timestamp with time zone,
    CONSTRAINT ck_session_attachment_mutation_claims_attachment_scope CHECK (((session_id IS NULL) = (attachment_id IS NULL))),
    CONSTRAINT ck_session_attachment_mutation_claims_status CHECK (((status)::text = ANY (ARRAY['active'::text, 'completed'::text, 'failed'::text, 'expired'::text]))),
    CONSTRAINT ck_session_attachment_mutation_claims_user_scope CHECK (((attachment_id IS NOT NULL) OR (user_id IS NULL)))
);


--
-- Name: session_attachment_placement_intents; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.session_attachment_placement_intents (
    id uuid NOT NULL,
    operation_id uuid NOT NULL,
    attachment_id uuid NOT NULL,
    user_id uuid NOT NULL,
    authoring_context_id uuid NOT NULL,
    target_compute_endpoint_id uuid NOT NULL,
    target_materialization_binding_id uuid,
    adoption_source_binding_id uuid,
    adoption_worktree_path text,
    workspace_id uuid NOT NULL,
    selection_version integer NOT NULL,
    authoring_compute_pool_id uuid,
    authoring_pool_version integer NOT NULL,
    strategy character varying(32) NOT NULL,
    connection_generation bigint,
    ensure_request_id character varying(255),
    status character varying(32) NOT NULL,
    lease_expires_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    completed_at timestamp with time zone,
    CONSTRAINT ck_session_attachment_placement_intents_authoring_pool_version CHECK ((authoring_pool_version >= 0)),
    CONSTRAINT ck_session_attachment_placement_intents_generation CHECK (((connection_generation IS NULL) OR (connection_generation > 0))),
    CONSTRAINT ck_session_attachment_placement_intents_lease CHECK ((((status)::text = 'dispatching'::text) = (lease_expires_at IS NOT NULL))),
    CONSTRAINT ck_session_attachment_placement_intents_selection_version CHECK ((selection_version >= 1)),
    CONSTRAINT ck_session_attachment_placement_intents_status CHECK (((status)::text = ANY (ARRAY['pending'::text, 'dispatching'::text, 'succeeded'::text, 'failed'::text, 'expired'::text]))),
    CONSTRAINT ck_session_attachment_placement_intents_strategy CHECK (((strategy)::text = ANY (ARRAY['reuse_existing'::text, 'portable'::text, 'published_head'::text, 'adopt_existing'::text, 'adopt'::text]))),
    CONSTRAINT ck_session_attachment_placement_intents_adoption CHECK (((strategy = 'adopt_existing') = (adoption_source_binding_id IS NOT NULL)) AND ((strategy IN ('adopt_existing', 'adopt')) = (adoption_worktree_path IS NOT NULL)))
);


--
-- Name: session_attachments; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.session_attachments (
    id uuid NOT NULL,
    session_id uuid NOT NULL,
    user_id uuid NOT NULL,
    workspace_id uuid NOT NULL,
    "position" integer NOT NULL,
    seed_branch_name character varying(255),
    seed_commit_sha character varying(40),
    selected_authoring_context_id uuid NOT NULL,
    preferred_compute_endpoint_id uuid,
    preparation_failure_version integer,
    preparation_failure_json jsonb,
    version integer DEFAULT 1 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_session_attachments_seed_commit_sha CHECK (((seed_commit_sha IS NULL) OR ((char_length((seed_commit_sha)::text) = 40) AND ((seed_commit_sha)::text ~ '^[0-9a-f]{40}$'::text) AND (seed_branch_name IS NOT NULL)))),
    CONSTRAINT ck_session_attachments_version CHECK ((version >= 1))
);


--
-- Name: session_directives; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.session_directives (
    id uuid NOT NULL,
    transcript_id uuid NOT NULL,
    turn_owner_directive_id uuid,
    effective_principal_user_id uuid,
    submission_origin_kind character varying(16),
    submission_run_id uuid,
    submission_node_id text,
    submission_execution_attempt_id uuid,
    kind character varying(100) NOT NULL,
    status character varying(50) NOT NULL,
    coalescing_key character varying(255),
    source_run_id uuid,
    source_gate_firing_id uuid,
    payload jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    started_at timestamp with time zone,
    completed_at timestamp with time zone,
    CONSTRAINT ck_session_directives_submission_origin CHECK ((((submission_origin_kind IS NULL) AND (effective_principal_user_id IS NULL) AND (submission_run_id IS NULL) AND (submission_node_id IS NULL) AND (submission_execution_attempt_id IS NULL)) OR (((submission_origin_kind)::text = 'human'::text) AND (effective_principal_user_id IS NOT NULL) AND (submission_run_id IS NULL) AND (submission_node_id IS NULL) AND (submission_execution_attempt_id IS NULL)) OR (((submission_origin_kind)::text = 'action'::text) AND (effective_principal_user_id IS NOT NULL) AND (submission_run_id IS NOT NULL) AND (submission_node_id IS NOT NULL) AND (length(btrim((submission_node_id)::text)) > 0) AND (submission_execution_attempt_id IS NOT NULL))))
);


--
-- Name: session_events; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.session_events (
    id uuid NOT NULL,
    transcript_id uuid NOT NULL,
    seq integer NOT NULL,
    kind character varying(100) NOT NULL,
    directive_id uuid,
    turn_id uuid,
    turn_call_id uuid,
    pending_request_id uuid,
    payload jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: session_pending_requests; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.session_pending_requests (
    id uuid NOT NULL,
    request_id character varying(255) NOT NULL,
    turn_id uuid NOT NULL,
    turn_call_id uuid,
    approval_phase_index integer,
    kind character varying(64) NOT NULL,
    state character varying(64) NOT NULL,
    payload jsonb NOT NULL,
    response_payload jsonb,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    resolved_at timestamp with time zone
);


--
-- Name: session_process_sessions; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.session_process_sessions (
    id uuid NOT NULL,
    session_id uuid NOT NULL,
    transcript_id uuid,
    attachment_id uuid NOT NULL,
    start_turn_call_id uuid,
    compute_endpoint_id uuid NOT NULL,
    connection_generation bigint NOT NULL,
    materialization_binding_id uuid NOT NULL,
    state character varying(32) NOT NULL,
    tty boolean NOT NULL,
    exit_code integer,
    last_command_id uuid,
    final_projection jsonb,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    completed_at timestamp with time zone,
    CONSTRAINT ck_session_process_sessions_agent_provenance CHECK ((transcript_id IS NULL) = (start_turn_call_id IS NULL)),
    CONSTRAINT ck_session_process_sessions_generation CHECK ((connection_generation >= 1)),
    CONSTRAINT ck_session_process_sessions_state CHECK (((state)::text = ANY (ARRAY['starting'::text, 'running'::text, 'outcome_unknown'::text, 'exited'::text, 'terminated'::text, 'lost'::text])))
);


--
-- Name: session_stream_events; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.session_stream_events (
    transcript_id uuid NOT NULL,
    sequence bigint NOT NULL,
    origin_instance_id uuid NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT session_stream_events_payload_check CHECK ((jsonb_typeof(payload) = 'object'::text)),
    CONSTRAINT session_stream_events_canonical_payload_check CHECK (NOT (payload ? 'type')),
    CONSTRAINT session_stream_events_sequence_check CHECK ((sequence >= 1))
);


--
-- Name: session_stream_heads; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.session_stream_heads (
    transcript_id uuid NOT NULL,
    next_sequence bigint NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT session_stream_heads_next_sequence_check CHECK ((next_sequence >= 1))
);


--
-- Name: session_transcript_items; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.session_transcript_items (
    id uuid NOT NULL,
    session_id uuid NOT NULL,
    transcript_id uuid NOT NULL,
    seq integer NOT NULL,
    turn_id uuid,
    turn_call_id uuid,
    pending_request_id uuid,
    source_event_id uuid,
    role character varying(32) NOT NULL,
    kind character varying(100) NOT NULL,
    payload jsonb NOT NULL,
    visible_to_ui boolean NOT NULL,
    visible_to_model boolean NOT NULL,
    ui_visibility_ended_generation bigint,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_session_transcript_items_tool_call_link CHECK ((((kind)::text <> 'tool_call'::text) OR (turn_call_id IS NOT NULL))),
    CONSTRAINT ck_session_transcript_items_ui_visibility_ended_generation CHECK (((ui_visibility_ended_generation IS NULL) OR ((ui_visibility_ended_generation >= 2) AND (visible_to_ui = false))))
);


--
-- Name: session_transcript_runtime_claims; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.session_transcript_runtime_claims (
    provider_activity text CHECK (provider_activity IN ('model', 'compacting')),
    transcript_id uuid NOT NULL,
    team_id uuid NOT NULL,
    lifecycle_generation bigint NOT NULL,
    claim_token uuid NOT NULL,
    owner_process_id uuid NOT NULL,
    lease_expires_at timestamp with time zone NOT NULL,
    claimed_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_session_transcript_runtime_claims_generation CHECK ((lifecycle_generation >= 1))
);


--
-- Name: session_transcripts; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.session_transcripts (
    thinking jsonb,
    id uuid NOT NULL,
    session_id uuid NOT NULL,
    user_id uuid NOT NULL,
    visible boolean DEFAULT true NOT NULL,
    controller_run_id uuid,
    controller_node_id text,
    lifecycle_generation bigint DEFAULT 1 NOT NULL,
    context_generation bigint DEFAULT 1 NOT NULL,
    ui_visibility_generation bigint DEFAULT 1 NOT NULL,
    ordinal integer NOT NULL,
    approval_mode character varying(50) DEFAULT 'edits'::character varying NOT NULL,
    title character varying(120),
    memory_namespaces text[],
    starter_preview character varying(255) NOT NULL,
    status character varying(50) NOT NULL,
    pending_directive_count integer NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    ended_at timestamp with time zone,
    model_route_id uuid NOT NULL,
    CONSTRAINT ck_session_transcripts_approval_mode CHECK (((approval_mode)::text = ANY (ARRAY['ask'::text, 'edits'::text, 'skip'::text]))),
    CONSTRAINT ck_session_transcripts_context_generation CHECK ((context_generation >= 1)),
    CONSTRAINT ck_session_transcripts_controller_provenance CHECK ((((controller_run_id IS NULL) = (controller_node_id IS NULL)) AND ((controller_node_id IS NULL) OR (length(btrim((controller_node_id)::text)) > 0)))),
    CONSTRAINT ck_session_transcripts_hidden_controller CHECK ((visible OR (controller_run_id IS NOT NULL))),
    CONSTRAINT ck_session_transcripts_lifecycle_generation CHECK ((lifecycle_generation >= 1)),
    CONSTRAINT ck_session_transcripts_ui_visibility_generation CHECK ((ui_visibility_generation >= 1))
);


--
-- Name: session_turn_calls; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.session_turn_calls (
    id uuid NOT NULL,
    turn_id uuid NOT NULL,
    tool_index integer NOT NULL,
    tool_use_id character varying(255),
    tool_name character varying(255) NOT NULL,
    tool_input jsonb NOT NULL,
    routing_facts jsonb NOT NULL,
    invocation_meta jsonb NOT NULL,
    permission_decision jsonb NOT NULL,
    approval_phase_index integer,
    state character varying(64) NOT NULL,
    result_block jsonb,
    execution_attempt_count integer DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    started_at timestamp with time zone,
    completed_at timestamp with time zone,
    CONSTRAINT ck_session_turn_calls_execution_attempt_count CHECK ((execution_attempt_count >= 0))
);


--
-- Name: session_turns; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.session_turns (
    thinking jsonb,
    id uuid NOT NULL,
    session_id uuid NOT NULL,
    transcript_id uuid NOT NULL,
    source_directive_id uuid,
    turn_index integer NOT NULL,
    phase character varying(64) NOT NULL,
    provider_state_before jsonb,
    provider_state_after jsonb,
    context_generation bigint DEFAULT 1 NOT NULL,
    provider_disposition character varying(32) DEFAULT 'complete'::character varying NOT NULL,
    truncation_reason character varying(32) DEFAULT 'none'::character varying NOT NULL,
    active_context_tokens bigint DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    completed_at timestamp with time zone,
    input_tokens bigint DEFAULT 0 NOT NULL,
    output_tokens bigint DEFAULT 0 NOT NULL,
    cache_read_tokens bigint DEFAULT 0 NOT NULL,
    cache_write_tokens bigint DEFAULT 0 NOT NULL,
    reasoning_output_tokens bigint DEFAULT 0 NOT NULL,
    usage_kind character varying(50) DEFAULT 'session'::character varying NOT NULL,
    usage_pricing_status character varying(20) DEFAULT 'unpriced'::character varying NOT NULL,
    raw_cost_usd numeric(10,6),
    usage_cost_multiplier numeric(8,3) DEFAULT 1.0 NOT NULL,
    effective_cost_usd numeric(10,6),
    usage_ledger_id uuid,
    usage_metered_at timestamp with time zone,
    budget_status character varying(20) DEFAULT 'not_required'::character varying NOT NULL,
    budget_claimed_at timestamp with time zone,
    budget_consumed_at timestamp with time zone,
    model_id uuid NOT NULL,
    model_route_id uuid NOT NULL,
    inference_connection_id uuid NOT NULL,
    CONSTRAINT ck_session_turns_budget_status CHECK (((budget_status)::text = ANY (ARRAY['not_required'::text, 'pending'::text, 'processing'::text, 'completed'::text]))),
    CONSTRAINT ck_session_turns_context_generation CHECK ((context_generation >= 1)),
    CONSTRAINT ck_session_turns_extended_usage_nonnegative CHECK (((active_context_tokens >= 0) AND (cache_read_tokens >= 0) AND (cache_write_tokens >= 0) AND (reasoning_output_tokens >= 0))),
    CONSTRAINT ck_session_turns_external_budget CHECK ((((usage_pricing_status)::text <> 'external'::text) OR ((budget_status)::text = 'not_required'::text))),
    CONSTRAINT ck_session_turns_pricing_cost CHECK (((((usage_pricing_status)::text = 'priced'::text) AND (raw_cost_usd IS NOT NULL) AND (effective_cost_usd IS NOT NULL)) OR (((usage_pricing_status)::text = ANY (ARRAY['unpriced'::text, 'pending'::text, 'external'::text])) AND (raw_cost_usd IS NULL) AND (effective_cost_usd IS NULL)))),
    CONSTRAINT ck_session_turns_pricing_status CHECK (((usage_pricing_status)::text = ANY (ARRAY['unpriced'::text, 'pending'::text, 'priced'::text, 'external'::text]))),
    CONSTRAINT ck_session_turns_provider_disposition CHECK (((provider_disposition)::text = ANY (ARRAY['complete'::text, 'continue'::text, 'truncated'::text]))),
    CONSTRAINT ck_session_turns_terminal_disposition CHECK (((((provider_disposition)::text = ANY (ARRAY['complete'::text, 'continue'::text])) AND ((truncation_reason)::text = 'none'::text)) OR (((provider_disposition)::text = 'truncated'::text) AND ((truncation_reason)::text = ANY (ARRAY['output_limit'::text, 'context_limit'::text]))))),
    CONSTRAINT ck_session_turns_truncation_reason CHECK (((truncation_reason)::text = ANY (ARRAY['none'::text, 'output_limit'::text, 'context_limit'::text])))
);


--
-- Name: session_user_states; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.session_user_states (
    id uuid NOT NULL,
    session_id uuid NOT NULL,
    user_id uuid NOT NULL,
    authoring_compute_pool_id uuid,
    authoring_pool_version integer DEFAULT 1 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    last_activity timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_session_user_states_authoring_pool_version CHECK ((authoring_pool_version >= 1))
);


--
-- Name: team_invites; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.team_invites (
    id uuid NOT NULL,
    team_id uuid NOT NULL,
    email character varying(255) NOT NULL,
    role character varying(50) NOT NULL,
    token character varying(255) NOT NULL,
    status character varying(50) NOT NULL,
    invited_by uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    CONSTRAINT ck_team_invites_role CHECK (((role)::text = ANY (ARRAY[('admin'::character varying)::text, ('member'::character varying)::text]))),
    CONSTRAINT ck_team_invites_status CHECK (((status)::text = ANY ((ARRAY['pending'::character varying, 'accepted'::character varying, 'revoked'::character varying, 'expired'::character varying])::text[])))
);


--
-- Name: team_members; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.team_members (
    id uuid NOT NULL,
    team_id uuid NOT NULL,
    user_id uuid NOT NULL,
    role character varying(50) NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_team_members_role CHECK (((role)::text = ANY (ARRAY[('admin'::character varying)::text, ('member'::character varying)::text])))
);


--
-- Name: team_storage_usage; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.team_storage_usage (
    id uuid NOT NULL,
    team_id uuid NOT NULL,
    managed_blob_bytes bigint NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_team_storage_usage_managed_blob_bytes CHECK ((managed_blob_bytes >= 0))
);


--
-- Name: teams; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.teams (
    id uuid NOT NULL,
    name character varying(255) NOT NULL,
    slug character varying(255) NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone
);


--
-- Name: usage_ledger; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.usage_ledger (
    id uuid NOT NULL,
    user_id uuid,
    lab_id uuid,
    workspace_id uuid,
    session_id character varying(255) NOT NULL,
    input_tokens bigint NOT NULL,
    output_tokens bigint NOT NULL,
    num_turns bigint NOT NULL,
    cache_read_tokens bigint DEFAULT 0 NOT NULL,
    cache_write_tokens bigint DEFAULT 0 NOT NULL,
    reasoning_output_tokens bigint DEFAULT 0 NOT NULL,
    cost_usd numeric(10,6),
    team_id uuid,
    reported boolean DEFAULT false NOT NULL,
    metering_period character varying(7),
    usage_details json,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    turn_id uuid,
    usage_identity character varying(512),
    usage_budget_status character varying(20) DEFAULT 'not_required'::character varying NOT NULL,
    usage_budget_claimed_at timestamp with time zone,
    usage_budget_consumed_at timestamp with time zone,
    model_id uuid NOT NULL,
    model_route_id uuid NOT NULL,
    inference_connection_id uuid NOT NULL,
    CONSTRAINT ck_usage_ledger_budget_status CHECK (((usage_budget_status)::text = ANY (ARRAY['not_required'::text, 'pending'::text, 'processing'::text, 'completed'::text]))),
    CONSTRAINT ck_usage_ledger_unpriced_budget CHECK (((cost_usd IS NOT NULL) OR ((usage_budget_status)::text = 'not_required'::text))),
    CONSTRAINT ck_usage_ledger_cost_range CHECK (((cost_usd IS NULL) OR ((cost_usd >= (0)::numeric) AND (cost_usd <= 9999.999999)))),
    CONSTRAINT ck_usage_ledger_counts_nonnegative CHECK (((input_tokens >= 0) AND (output_tokens >= 0) AND (num_turns >= 0))),
    CONSTRAINT ck_usage_ledger_extended_counts_nonnegative CHECK (((cache_read_tokens >= 0) AND (cache_write_tokens >= 0) AND (reasoning_output_tokens >= 0))),
    CONSTRAINT ck_usage_ledger_session_canonical CHECK (((char_length((session_id)::text) > 0) AND ((session_id)::text !~ '^[[:space:]]|[[:space:]]$'::text)))
);


--
-- Name: users; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.users (
    id uuid NOT NULL,
    email character varying(255) NOT NULL,
    password_hash character varying(255),
    display_name character varying(255),
    is_active boolean NOT NULL,
    email_verified boolean DEFAULT false NOT NULL,
    personal_team_id uuid NOT NULL,
    selected_team_id uuid NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone,
    last_login_at timestamp with time zone
);


--
-- Name: workspaces; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.workspaces (
    id uuid NOT NULL,
    lab_id uuid NOT NULL,
    name character varying(255) NOT NULL,
    last_seen_at timestamp with time zone,
    repo_url character varying(512),
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: events id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.events ALTER COLUMN id SET DEFAULT nextval('public.events_id_seq'::regclass);


--
-- Name: live_event_transport sequence_id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.live_event_transport ALTER COLUMN sequence_id SET DEFAULT nextval('public.live_event_transport_sequence_id_seq'::regclass);


--
-- Name: artifact_uploads artifact_uploads_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.artifact_uploads
    ADD CONSTRAINT artifact_uploads_pkey PRIMARY KEY (id);


--
-- Name: artifacts artifacts_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.artifacts
    ADD CONSTRAINT artifacts_pkey PRIMARY KEY (id);


--
-- Name: artifacts artifacts_id_lab_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.artifacts
    ADD CONSTRAINT artifacts_id_lab_id_key UNIQUE (id, lab_id);


--
-- Name: athena_sessions athena_sessions_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.athena_sessions
    ADD CONSTRAINT athena_sessions_pkey PRIMARY KEY (id);


--
-- Name: audit_logs audit_logs_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.audit_logs
    ADD CONSTRAINT audit_logs_pkey PRIMARY KEY (id);


--
-- Name: authoring_context_discovery_refresh_claims authoring_context_discovery_refresh_claims_claim_token_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.authoring_context_discovery_refresh_claims
    ADD CONSTRAINT authoring_context_discovery_refresh_claims_claim_token_key UNIQUE (claim_token);


--
-- Name: authoring_context_discovery_refresh_claims authoring_context_discovery_refresh_claims_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.authoring_context_discovery_refresh_claims
    ADD CONSTRAINT authoring_context_discovery_refresh_claims_pkey PRIMARY KEY (materialization_binding_id);


--
-- Name: authoring_context_verification_states authoring_context_verification_states_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.authoring_context_verification_states
    ADD CONSTRAINT authoring_context_verification_states_pkey PRIMARY KEY (id);


--
-- Name: authoring_contexts authoring_contexts_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.authoring_contexts
    ADD CONSTRAINT authoring_contexts_pkey PRIMARY KEY (id);


--
-- Name: code_bundle_uploads code_bundle_uploads_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.code_bundle_uploads
    ADD CONSTRAINT code_bundle_uploads_pkey PRIMARY KEY (id);


--
-- Name: code_bundles code_bundles_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.code_bundles
    ADD CONSTRAINT code_bundles_pkey PRIMARY KEY (id);


--
-- Name: compiled_execution_plans compiled_execution_plans_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compiled_execution_plans
    ADD CONSTRAINT compiled_execution_plans_pkey PRIMARY KEY (id);


--
-- Name: compiled_execution_plans compiled_execution_plans_run_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compiled_execution_plans
    ADD CONSTRAINT compiled_execution_plans_run_id_key UNIQUE (run_id);


--
-- Name: compute_endpoint_backend_reconciliation_queue compute_endpoint_backend_reconciliation_backend_generation_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_endpoint_backend_reconciliation_queue
    ADD CONSTRAINT compute_endpoint_backend_reconciliation_backend_generation_key UNIQUE (compute_endpoint_backend_id, connection_generation, contact_lost_at);


--
-- Name: compute_endpoint_backend_reconciliation_queue compute_endpoint_backend_reconciliation_queue_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_endpoint_backend_reconciliation_queue
    ADD CONSTRAINT compute_endpoint_backend_reconciliation_queue_pkey PRIMARY KEY (id);


--
-- Name: compute_endpoint_backends compute_endpoint_backends_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_endpoint_backends
    ADD CONSTRAINT compute_endpoint_backends_pkey PRIMARY KEY (id);


--
-- Name: compute_endpoint_credentials compute_endpoint_credentials_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_endpoint_credentials
    ADD CONSTRAINT compute_endpoint_credentials_pkey PRIMARY KEY (id);


--
-- Name: compute_endpoint_credentials compute_endpoint_credentials_token_hash_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_endpoint_credentials
    ADD CONSTRAINT compute_endpoint_credentials_token_hash_key UNIQUE (token_hash);


--
-- Name: compute_endpoint_outbound_commands compute_endpoint_outbound_commands_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_endpoint_outbound_commands
    ADD CONSTRAINT compute_endpoint_outbound_commands_pkey PRIMARY KEY (id);


--
-- Name: compute_endpoint_repository_mounts compute_endpoint_repository_mounts_compute_endpoint_id_workspac; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_endpoint_repository_mounts
    ADD CONSTRAINT compute_endpoint_repository_mounts_compute_endpoint_id_workspac UNIQUE (compute_endpoint_id, workspace_id);


--
-- Name: compute_endpoint_repository_mounts compute_endpoint_repository_mounts_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_endpoint_repository_mounts
    ADD CONSTRAINT compute_endpoint_repository_mounts_pkey PRIMARY KEY (id);


--
-- Name: compute_endpoints compute_endpoints_id_pool_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_endpoints
    ADD CONSTRAINT compute_endpoints_id_pool_key UNIQUE (id, compute_pool_id);


--
-- Name: compute_endpoints compute_endpoints_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_endpoints
    ADD CONSTRAINT compute_endpoints_pkey PRIMARY KEY (id);


--
-- Name: compute_identities compute_identities_id_pool_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_identities
    ADD CONSTRAINT compute_identities_id_pool_key UNIQUE (id, compute_pool_id);


--
-- Name: compute_identities compute_identities_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_identities
    ADD CONSTRAINT compute_identities_pkey PRIMARY KEY (id);


--
-- Name: compute_identities compute_identities_pool_name_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_identities
    ADD CONSTRAINT compute_identities_pool_name_key UNIQUE (compute_pool_id, owner_user_id, name);


--
-- Name: compute_identity_tokens compute_identity_tokens_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_identity_tokens
    ADD CONSTRAINT compute_identity_tokens_pkey PRIMARY KEY (id);


--
-- Name: compute_identity_tokens compute_identity_tokens_token_hash_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_identity_tokens
    ADD CONSTRAINT compute_identity_tokens_token_hash_key UNIQUE (token_hash);


--
-- Name: compute_pools compute_pools_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_pools
    ADD CONSTRAINT compute_pools_pkey PRIMARY KEY (id);


--
-- Name: context_materialization_bindings context_materialization_bindings_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.context_materialization_bindings
    ADD CONSTRAINT context_materialization_bindings_pkey PRIMARY KEY (id);


--
-- Name: context_materialization_observations context_materialization_observations_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.context_materialization_observations
    ADD CONSTRAINT context_materialization_observations_pkey PRIMARY KEY (materialization_binding_id);


--
-- Name: core_control_idempotency_keys core_control_idempotency_keys_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.core_control_idempotency_keys
    ADD CONSTRAINT core_control_idempotency_keys_pkey PRIMARY KEY (request_id, command_kind, command_scope);


--
-- Name: credentials credentials_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.credentials
    ADD CONSTRAINT credentials_pkey PRIMARY KEY (id);


--
-- Name: events events_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.events
    ADD CONSTRAINT events_pkey PRIMARY KEY (id);


--
-- Name: execution_attempts execution_attempts_id_run_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.execution_attempts
    ADD CONSTRAINT execution_attempts_id_run_id_key UNIQUE (id, run_id);


--
-- Name: execution_attempts execution_attempts_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.execution_attempts
    ADD CONSTRAINT execution_attempts_pkey PRIMARY KEY (id);


--
-- Name: execution_attempts execution_attempts_run_id_node_id_attempt_number_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.execution_attempts
    ADD CONSTRAINT execution_attempts_run_id_node_id_attempt_number_key UNIQUE (run_id, node_id, attempt_number);


--
-- Name: execution_output_preparations execution_output_preparations_dispatch_name_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.execution_output_preparations
    ADD CONSTRAINT execution_output_preparations_dispatch_name_key UNIQUE (execution_attempt_id, dispatch_id, output_name);


--
-- Name: execution_output_preparations execution_output_preparations_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.execution_output_preparations
    ADD CONSTRAINT execution_output_preparations_pkey PRIMARY KEY (id);


--
-- Name: execution_outputs execution_outputs_attempt_output_name_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.execution_outputs
    ADD CONSTRAINT execution_outputs_attempt_output_name_key UNIQUE (execution_attempt_id, output_name);


--
-- Name: execution_outputs execution_outputs_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.execution_outputs
    ADD CONSTRAINT execution_outputs_pkey PRIMARY KEY (id);


--
-- Name: experiments experiments_id_lab_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.experiments
    ADD CONSTRAINT experiments_id_lab_id_key UNIQUE (id, lab_id);


--
-- Name: experiments experiments_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.experiments
    ADD CONSTRAINT experiments_pkey PRIMARY KEY (id);


--
-- Name: gate_firing_actions gate_firing_actions_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.gate_firing_actions
    ADD CONSTRAINT gate_firing_actions_pkey PRIMARY KEY (gate_firing_id, action_index);


--
-- Name: gate_firings gate_firings_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.gate_firings
    ADD CONSTRAINT gate_firings_pkey PRIMARY KEY (id);


--
-- Name: gate_wake_targets gate_wake_targets_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.gate_wake_targets
    ADD CONSTRAINT gate_wake_targets_pkey PRIMARY KEY (gate_id, action_index);


--
-- Name: gates gates_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.gates
    ADD CONSTRAINT gates_pkey PRIMARY KEY (id);


--
-- Name: identity_links identity_links_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.identity_links
    ADD CONSTRAINT identity_links_pkey PRIMARY KEY (id);


--
-- Name: image_builds image_builds_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.image_builds
    ADD CONSTRAINT image_builds_pkey PRIMARY KEY (id);


--
-- Name: image_versions image_versions_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.image_versions
    ADD CONSTRAINT image_versions_pkey PRIMARY KEY (id);


--
-- Name: inference_catalog_settings inference_catalog_settings_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.inference_catalog_settings
    ADD CONSTRAINT inference_catalog_settings_pkey PRIMARY KEY (singleton);


--
-- Name: inference_connections inference_connections_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.inference_connections
    ADD CONSTRAINT inference_connections_pkey PRIMARY KEY (id);


--
-- Name: interactive_connection_leases interactive_connection_leases_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.interactive_connection_leases
    ADD CONSTRAINT interactive_connection_leases_pkey PRIMARY KEY (lease_id);


--
-- Name: lab_members lab_members_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.lab_members
    ADD CONSTRAINT lab_members_pkey PRIMARY KEY (id);


--
-- Name: lab_run_number_allocators lab_run_number_allocators_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.lab_run_number_allocators
    ADD CONSTRAINT lab_run_number_allocators_pkey PRIMARY KEY (lab_id);


--
-- Name: labs labs_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.labs
    ADD CONSTRAINT labs_pkey PRIMARY KEY (id);


--
-- Name: live_discovery_payloads live_discovery_payloads_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.live_discovery_payloads
    ADD CONSTRAINT live_discovery_payloads_pkey PRIMARY KEY (materialization_binding_id);


--
-- Name: live_event_transport live_event_transport_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.live_event_transport
    ADD CONSTRAINT live_event_transport_pkey PRIMARY KEY (sequence_id);


--
-- Name: login_sessions login_sessions_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.login_sessions
    ADD CONSTRAINT login_sessions_pkey PRIMARY KEY (id);


--
-- Name: managed_artifact_blobs managed_artifact_blobs_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.managed_artifact_blobs
    ADD CONSTRAINT managed_artifact_blobs_pkey PRIMARY KEY (id);


--
-- Name: managed_storage_deletions managed_storage_deletions_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.managed_storage_deletions
    ADD CONSTRAINT managed_storage_deletions_pkey PRIMARY KEY (id);


--
-- Name: model_route_pricing model_route_pricing_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.model_route_pricing
    ADD CONSTRAINT model_route_pricing_pkey PRIMARY KEY (id);


--
-- Name: model_routes model_routes_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.model_routes
    ADD CONSTRAINT model_routes_pkey PRIMARY KEY (id);


--
-- Name: models models_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.models
    ADD CONSTRAINT models_pkey PRIMARY KEY (id);


--
-- Name: overlay_inspectors overlay_inspectors_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.overlay_inspectors
    ADD CONSTRAINT overlay_inspectors_pkey PRIMARY KEY (id);


--
-- Name: provider_connection_secret_versions provider_connection_secret_versions_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.provider_connection_secret_versions
    ADD CONSTRAINT provider_connection_secret_versions_pkey PRIMARY KEY (id);


--
-- Name: provider_connections provider_connections_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.provider_connections
    ADD CONSTRAINT provider_connections_pkey PRIMARY KEY (id);


--
-- Name: published_branch_heads published_branch_heads_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.published_branch_heads
    ADD CONSTRAINT published_branch_heads_pkey PRIMARY KEY (id);


--
-- Name: published_snapshots published_snapshots_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.published_snapshots
    ADD CONSTRAINT published_snapshots_pkey PRIMARY KEY (id);


--
-- Name: refresh_tokens refresh_tokens_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.refresh_tokens
    ADD CONSTRAINT refresh_tokens_pkey PRIMARY KEY (id);


--
-- Name: run_event_delivery_state run_event_delivery_state_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.run_event_delivery_state
    ADD CONSTRAINT run_event_delivery_state_pkey PRIMARY KEY (singleton);


--
-- Name: run_event_heads run_event_heads_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.run_event_heads
    ADD CONSTRAINT run_event_heads_pkey PRIMARY KEY (run_id);


--
-- Name: run_input_lineage run_input_lineage_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.run_input_lineage
    ADD CONSTRAINT run_input_lineage_pkey PRIMARY KEY (run_id, input_path);


--
-- Name: run_policy_state run_policy_state_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.run_policy_state
    ADD CONSTRAINT run_policy_state_pkey PRIMARY KEY (run_id);


--
-- Name: run_preparations run_preparations_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.run_preparations
    ADD CONSTRAINT run_preparations_pkey PRIMARY KEY (run_id);


--
-- Name: run_profiles run_profiles_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.run_profiles
    ADD CONSTRAINT run_profiles_pkey PRIMARY KEY (id);


--
-- Name: run_wake_transcript_seeds run_wake_transcript_seeds_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.run_wake_transcript_seeds
    ADD CONSTRAINT run_wake_transcript_seeds_pkey PRIMARY KEY (run_id);


--
-- Name: runs runs_lab_id_run_number_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.runs
    ADD CONSTRAINT runs_lab_id_run_number_key UNIQUE (lab_id, run_number);


--
-- Name: runs runs_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.runs
    ADD CONSTRAINT runs_pkey PRIMARY KEY (id);


--
-- Name: runtime_call_input_uploads runtime_call_input_uploads_parent_call_input_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.runtime_call_input_uploads
    ADD CONSTRAINT runtime_call_input_uploads_parent_call_input_key UNIQUE (parent_execution_attempt_id, call_key, input_name);


--
-- Name: runtime_call_input_uploads runtime_call_input_uploads_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.runtime_call_input_uploads
    ADD CONSTRAINT runtime_call_input_uploads_pkey PRIMARY KEY (upload_id);


--
-- Name: runtime_call_inputs runtime_call_inputs_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.runtime_call_inputs
    ADD CONSTRAINT runtime_call_inputs_pkey PRIMARY KEY (runtime_call_id, input_name);


--
-- Name: runtime_call_outputs runtime_call_outputs_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.runtime_call_outputs
    ADD CONSTRAINT runtime_call_outputs_pkey PRIMARY KEY (runtime_call_id, output_name);


--
-- Name: runtime_calls runtime_calls_parent_attempt_call_key_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.runtime_calls
    ADD CONSTRAINT runtime_calls_parent_attempt_call_key_key UNIQUE (parent_execution_attempt_id, call_key);


--
-- Name: runtime_calls runtime_calls_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.runtime_calls
    ADD CONSTRAINT runtime_calls_pkey PRIMARY KEY (id);


--
-- Name: session_attachment_initialization_intents session_attachment_initialization_intents_command_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachment_initialization_intents
    ADD CONSTRAINT session_attachment_initialization_intents_command_id_key UNIQUE (command_id);


--
-- Name: session_attachment_initialization_intents session_attachment_initialization_intents_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachment_initialization_intents
    ADD CONSTRAINT session_attachment_initialization_intents_pkey PRIMARY KEY (id);


--
-- Name: session_attachment_mutation_claims session_attachment_mutation_claims_claim_token_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachment_mutation_claims
    ADD CONSTRAINT session_attachment_mutation_claims_claim_token_key UNIQUE (claim_token);


--
-- Name: session_attachment_mutation_claims session_attachment_mutation_claims_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachment_mutation_claims
    ADD CONSTRAINT session_attachment_mutation_claims_pkey PRIMARY KEY (id);


--
-- Name: session_attachment_placement_intents session_attachment_placement_intents_ensure_request_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachment_placement_intents
    ADD CONSTRAINT session_attachment_placement_intents_ensure_request_id_key UNIQUE (ensure_request_id);


--
-- Name: session_attachment_placement_intents session_attachment_placement_intents_operation_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachment_placement_intents
    ADD CONSTRAINT session_attachment_placement_intents_operation_id_key UNIQUE (operation_id);


--
-- Name: session_attachment_placement_intents session_attachment_placement_intents_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachment_placement_intents
    ADD CONSTRAINT session_attachment_placement_intents_pkey PRIMARY KEY (id);


--
-- Name: session_attachments session_attachments_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachments
    ADD CONSTRAINT session_attachments_pkey PRIMARY KEY (id);


--
-- Name: session_directives session_directives_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_directives
    ADD CONSTRAINT session_directives_pkey PRIMARY KEY (id);


--
-- Name: session_events session_events_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_events
    ADD CONSTRAINT session_events_pkey PRIMARY KEY (id);


--
-- Name: session_events session_events_transcript_id_seq_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_events
    ADD CONSTRAINT session_events_transcript_id_seq_key UNIQUE (transcript_id, seq);


--
-- Name: session_pending_requests session_pending_requests_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_pending_requests
    ADD CONSTRAINT session_pending_requests_pkey PRIMARY KEY (id);


--
-- Name: session_process_sessions session_process_sessions_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_process_sessions
    ADD CONSTRAINT session_process_sessions_pkey PRIMARY KEY (id);


--
-- Name: session_process_sessions session_process_sessions_start_turn_call_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_process_sessions
    ADD CONSTRAINT session_process_sessions_start_turn_call_id_key UNIQUE (start_turn_call_id);


--
-- Name: session_stream_events session_stream_events_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_stream_events
    ADD CONSTRAINT session_stream_events_pkey PRIMARY KEY (transcript_id, sequence);


--
-- Name: session_stream_heads session_stream_heads_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_stream_heads
    ADD CONSTRAINT session_stream_heads_pkey PRIMARY KEY (transcript_id);


--
-- Name: session_transcript_items session_transcript_items_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_transcript_items
    ADD CONSTRAINT session_transcript_items_pkey PRIMARY KEY (id);


--
-- Name: session_transcript_items session_transcript_items_transcript_id_seq_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_transcript_items
    ADD CONSTRAINT session_transcript_items_transcript_id_seq_key UNIQUE (transcript_id, seq);


--
-- Name: session_transcript_runtime_claims session_transcript_runtime_claims_claim_token_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_transcript_runtime_claims
    ADD CONSTRAINT session_transcript_runtime_claims_claim_token_key UNIQUE (claim_token);


--
-- Name: session_transcript_runtime_claims session_transcript_runtime_claims_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_transcript_runtime_claims
    ADD CONSTRAINT session_transcript_runtime_claims_pkey PRIMARY KEY (transcript_id);


--
-- Name: session_transcripts session_transcripts_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_transcripts
    ADD CONSTRAINT session_transcripts_pkey PRIMARY KEY (id);


--
-- Name: session_turn_calls session_turn_calls_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_turn_calls
    ADD CONSTRAINT session_turn_calls_pkey PRIMARY KEY (id);


--
-- Name: session_turns session_turns_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_turns
    ADD CONSTRAINT session_turns_pkey PRIMARY KEY (id);


--
-- Name: session_turns session_turns_transcript_id_turn_index_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_turns
    ADD CONSTRAINT session_turns_transcript_id_turn_index_key UNIQUE (transcript_id, turn_index);


--
-- Name: session_user_states session_user_states_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_user_states
    ADD CONSTRAINT session_user_states_pkey PRIMARY KEY (id);


--
-- Name: team_invites team_invites_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.team_invites
    ADD CONSTRAINT team_invites_pkey PRIMARY KEY (id);


--
-- Name: team_members team_members_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.team_members
    ADD CONSTRAINT team_members_pkey PRIMARY KEY (id);


--
-- Name: team_storage_usage team_storage_usage_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.team_storage_usage
    ADD CONSTRAINT team_storage_usage_pkey PRIMARY KEY (id);


--
-- Name: teams teams_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.teams
    ADD CONSTRAINT teams_pkey PRIMARY KEY (id);


--
-- Name: authoring_contexts uq_authoring_contexts_workspace_branch; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.authoring_contexts
    ADD CONSTRAINT uq_authoring_contexts_workspace_branch UNIQUE (workspace_id, branch_name);


--
-- Name: code_bundles uq_code_bundles_repo_commit; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.code_bundles
    ADD CONSTRAINT uq_code_bundles_repo_commit UNIQUE (lab_id, repo_url, commit_sha);


--
-- Name: compute_endpoint_backends uq_compute_endpoint_backends_endpoint_backend; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_endpoint_backends
    ADD CONSTRAINT uq_compute_endpoint_backends_endpoint_backend UNIQUE (compute_endpoint_id, backend);


--
-- Name: compute_endpoint_backends uq_compute_endpoint_backends_endpoint; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_endpoint_backends
    ADD CONSTRAINT uq_compute_endpoint_backends_endpoint UNIQUE (compute_endpoint_id);


--
-- Name: compute_endpoint_outbound_commands uq_compute_endpoint_outbound_commands_result_id; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_endpoint_outbound_commands
    ADD CONSTRAINT uq_compute_endpoint_outbound_commands_result_id UNIQUE (result_id);


--
-- Name: context_materialization_bindings uq_context_materialization_bindings_identity_context; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.context_materialization_bindings
    ADD CONSTRAINT uq_context_materialization_bindings_identity_context UNIQUE (id, authoring_context_id);


--
-- Name: credentials uq_credentials_lab_id_name; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.credentials
    ADD CONSTRAINT uq_credentials_lab_id_name UNIQUE (lab_id, name);


--
-- Name: events uq_events_delivery_sequence; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.events
    ADD CONSTRAINT uq_events_delivery_sequence UNIQUE (delivery_sequence);


--
-- Name: events uq_events_id_run_sequence; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.events
    ADD CONSTRAINT uq_events_id_run_sequence UNIQUE (id, run_sequence);


--
-- Name: events uq_events_run_sequence; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.events
    ADD CONSTRAINT uq_events_run_sequence UNIQUE (run_id, run_sequence);


--
-- Name: gate_firings uq_gate_firings_gate_trigger_event; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.gate_firings
    ADD CONSTRAINT uq_gate_firings_gate_trigger_event UNIQUE (gate_id, trigger_event_id);


--
-- Name: identity_links uq_identity_links_provider_subject; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.identity_links
    ADD CONSTRAINT uq_identity_links_provider_subject UNIQUE (provider_id, issuer, subject);


--
-- Name: image_versions uq_image_versions_spec; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.image_versions
    ADD CONSTRAINT uq_image_versions_spec UNIQUE (lab_id, repo_url, image_spec_hash, fingerprint_mode, image_fingerprint, platform);


--
-- Name: lab_members uq_lab_member; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.lab_members
    ADD CONSTRAINT uq_lab_member UNIQUE (lab_id, user_id);


--
-- Name: managed_artifact_blobs uq_managed_artifact_blobs_lab_hash; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.managed_artifact_blobs
    ADD CONSTRAINT uq_managed_artifact_blobs_lab_hash UNIQUE (lab_id, content_hash);


--
-- Name: managed_storage_deletions uq_managed_storage_deletions_object; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.managed_storage_deletions
    ADD CONSTRAINT uq_managed_storage_deletions_object UNIQUE (store_role, object_key);


--
-- Name: model_route_pricing uq_model_route_pricing_route; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.model_route_pricing
    ADD CONSTRAINT uq_model_route_pricing_route UNIQUE (model_route_id);


--
-- Name: model_routes uq_model_routes_identity_tuple; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.model_routes
    ADD CONSTRAINT uq_model_routes_identity_tuple UNIQUE (id, model_id, inference_connection_id);


--
-- Name: model_routes uq_model_routes_mapping; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.model_routes
    ADD CONSTRAINT uq_model_routes_mapping UNIQUE (model_id, inference_connection_id, adapter);


--
-- Name: provider_connections uq_provider_connections_lab_id_name; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.provider_connections
    ADD CONSTRAINT uq_provider_connections_lab_id_name UNIQUE (lab_id, name);


--
-- Name: published_branch_heads uq_published_branch_heads_lab_repo_branch; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.published_branch_heads
    ADD CONSTRAINT uq_published_branch_heads_lab_repo_branch UNIQUE (lab_id, repo_id, branch_name);


--
-- Name: published_snapshots uq_published_snapshots_lab_repo_commit; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.published_snapshots
    ADD CONSTRAINT uq_published_snapshots_lab_repo_commit UNIQUE (lab_id, repo_id, commit_sha);


--
-- Name: run_profiles uq_run_profiles_lab_name; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.run_profiles
    ADD CONSTRAINT uq_run_profiles_lab_name UNIQUE (lab_id, name);


--
-- Name: session_attachments uq_session_attachments_session_user_authoring_context; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachments
    ADD CONSTRAINT uq_session_attachments_session_user_authoring_context UNIQUE (session_id, user_id, selected_authoring_context_id);


--
-- Name: session_attachments uq_session_attachments_session_user_position; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachments
    ADD CONSTRAINT uq_session_attachments_session_user_position UNIQUE (session_id, user_id, "position");


--
-- Name: session_directives uq_session_directives_source_gate_firing; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_directives
    ADD CONSTRAINT uq_session_directives_source_gate_firing UNIQUE (source_gate_firing_id);


--
-- Name: session_transcripts uq_session_transcripts_session_user_ordinal; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_transcripts
    ADD CONSTRAINT uq_session_transcripts_session_user_ordinal UNIQUE (session_id, user_id, ordinal);


--
-- Name: session_user_states uq_session_user_states_session_user; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_user_states
    ADD CONSTRAINT uq_session_user_states_session_user UNIQUE (session_id, user_id);


--
-- Name: team_members uq_team_member_team_user; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.team_members
    ADD CONSTRAINT uq_team_member_team_user UNIQUE (team_id, user_id);


--
-- Name: usage_ledger usage_ledger_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.usage_ledger
    ADD CONSTRAINT usage_ledger_pkey PRIMARY KEY (id);


--
-- Name: usage_ledger usage_ledger_turn_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.usage_ledger
    ADD CONSTRAINT usage_ledger_turn_id_key UNIQUE (turn_id);


--
-- Name: usage_ledger usage_ledger_usage_identity_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.usage_ledger
    ADD CONSTRAINT usage_ledger_usage_identity_key UNIQUE (usage_identity);


--
-- Name: users users_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.users
    ADD CONSTRAINT users_pkey PRIMARY KEY (id);


--
-- Name: workspaces workspaces_lab_id_repo_url_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.workspaces
    ADD CONSTRAINT workspaces_lab_id_repo_url_key UNIQUE (lab_id, repo_url);


--
-- Name: workspaces workspaces_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.workspaces
    ADD CONSTRAINT workspaces_pkey PRIMARY KEY (id);


--
-- Name: ix_artifact_uploads_artifact_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_artifact_uploads_artifact_id ON public.artifact_uploads USING btree (artifact_id);


--
-- Name: ix_artifact_uploads_execution_attempt_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_artifact_uploads_execution_attempt_id ON public.artifact_uploads USING btree (execution_attempt_id);


--
-- Name: ix_artifact_uploads_lab_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_artifact_uploads_lab_id ON public.artifact_uploads USING btree (lab_id);


--
-- Name: ix_artifact_uploads_run_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_artifact_uploads_run_id ON public.artifact_uploads USING btree (run_id);


--
-- Name: ix_artifact_uploads_status; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_artifact_uploads_status ON public.artifact_uploads USING btree (status);


--
-- Name: ix_artifacts_content_hash; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_artifacts_content_hash ON public.artifacts USING btree (content_hash);


--
-- Name: ix_artifacts_lab_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_artifacts_lab_id ON public.artifacts USING btree (lab_id);


--
-- Name: ix_artifacts_provider_connection_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_artifacts_provider_connection_id ON public.artifacts USING btree (provider_connection_id);


--
-- Name: ix_artifacts_run_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_artifacts_run_id ON public.artifacts USING btree (run_id);


--
-- Name: ix_athena_sessions_archived_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_athena_sessions_archived_at ON public.athena_sessions USING btree (archived_at);


--
-- Name: ix_athena_sessions_created_by_user_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_athena_sessions_created_by_user_id ON public.athena_sessions USING btree (created_by_user_id);


--
-- Name: ix_athena_sessions_lab_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_athena_sessions_lab_id ON public.athena_sessions USING btree (lab_id);


--
-- Name: ix_athena_sessions_visible_by_lab; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_athena_sessions_visible_by_lab ON public.athena_sessions USING btree (lab_id, last_activity DESC, created_at DESC, id DESC) WHERE ((visible = true) AND (archived_at IS NULL) AND (archive_operation_id IS NULL));


--
-- Name: ix_audit_logs_action; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_audit_logs_action ON public.audit_logs USING btree (action);


--
-- Name: ix_audit_logs_created_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_audit_logs_created_at ON public.audit_logs USING btree (created_at);


--
-- Name: ix_audit_logs_lab_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_audit_logs_lab_id ON public.audit_logs USING btree (lab_id);


--
-- Name: ix_audit_logs_user_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_audit_logs_user_id ON public.audit_logs USING btree (user_id);


--
-- Name: ix_authoring_context_verification_states_authoring_context_id; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX ix_authoring_context_verification_states_authoring_context_id ON public.authoring_context_verification_states USING btree (authoring_context_id);


--
-- Name: ix_authoring_context_verification_states_last_verified_snapshot; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_authoring_context_verification_states_last_verified_snapshot ON public.authoring_context_verification_states USING btree (last_verified_snapshot_commit_sha);


--
-- Name: ix_authoring_contexts_branch_name; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_authoring_contexts_branch_name ON public.authoring_contexts USING btree (branch_name);


--
-- Name: ix_authoring_contexts_lab_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_authoring_contexts_lab_id ON public.authoring_contexts USING btree (lab_id);


--
-- Name: ix_authoring_contexts_repo_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_authoring_contexts_repo_id ON public.authoring_contexts USING btree (repo_id);


--
-- Name: ix_authoring_contexts_workspace_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_authoring_contexts_workspace_id ON public.authoring_contexts USING btree (workspace_id);


--
-- Name: ix_code_bundle_uploads_code_bundle_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_code_bundle_uploads_code_bundle_id ON public.code_bundle_uploads USING btree (code_bundle_id);


--
-- Name: ix_code_bundle_uploads_commit_sha; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_code_bundle_uploads_commit_sha ON public.code_bundle_uploads USING btree (commit_sha);


--
-- Name: ix_code_bundle_uploads_expected_content_hash; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_code_bundle_uploads_expected_content_hash ON public.code_bundle_uploads USING btree (expected_content_hash);


--
-- Name: ix_code_bundle_uploads_lab_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_code_bundle_uploads_lab_id ON public.code_bundle_uploads USING btree (lab_id);


--
-- Name: ix_code_bundle_uploads_repo_url; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_code_bundle_uploads_repo_url ON public.code_bundle_uploads USING btree (repo_url);


--
-- Name: ix_code_bundle_uploads_status; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_code_bundle_uploads_status ON public.code_bundle_uploads USING btree (status);


--
-- Name: ix_code_bundles_commit_sha; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_code_bundles_commit_sha ON public.code_bundles USING btree (commit_sha);


--
-- Name: ix_code_bundles_content_hash; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_code_bundles_content_hash ON public.code_bundles USING btree (content_hash);


--
-- Name: ix_code_bundles_lab_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_code_bundles_lab_id ON public.code_bundles USING btree (lab_id);


--
-- Name: ix_code_bundles_repo_url; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_code_bundles_repo_url ON public.code_bundles USING btree (repo_url);


--
-- Name: ix_compute_endpoint_backend_reconciliation_pending; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_compute_endpoint_backend_reconciliation_pending ON public.compute_endpoint_backend_reconciliation_queue USING btree (created_at) WHERE (completed_at IS NULL);


--
-- Name: ix_compute_endpoint_backends_disconnected_gc; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_compute_endpoint_backends_disconnected_gc ON public.compute_endpoint_backends USING btree (disconnected_at) WHERE ((status)::text = 'disconnected'::text);


--
-- Name: ix_compute_endpoint_backends_endpoint; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_compute_endpoint_backends_endpoint ON public.compute_endpoint_backends USING btree (compute_endpoint_id);


--
-- Name: ix_compute_endpoint_backends_live_heartbeat; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_compute_endpoint_backends_live_heartbeat ON public.compute_endpoint_backends USING btree (last_heartbeat_at) WHERE ((status)::text = 'connected'::text);


--
-- Name: ix_compute_endpoint_credentials_active; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_compute_endpoint_credentials_active ON public.compute_endpoint_credentials USING btree (compute_endpoint_id, kind, expires_at) WHERE (revoked_at IS NULL);


--
-- Name: ix_compute_endpoint_credentials_endpoint_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_compute_endpoint_credentials_endpoint_id ON public.compute_endpoint_credentials USING btree (compute_endpoint_id);


--
-- Name: ix_compute_endpoint_outbound_commands_pending; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_compute_endpoint_outbound_commands_pending ON public.compute_endpoint_outbound_commands USING btree (compute_endpoint_id, target_connection_generation, created_at, id) WHERE (accepted_at IS NULL);


--
-- Name: ix_compute_endpoint_outbound_commands_results; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_compute_endpoint_outbound_commands_results ON public.compute_endpoint_outbound_commands USING btree (compute_endpoint_id, target_connection_generation, completed_at, id) WHERE (completed_at IS NOT NULL);


--
-- Name: ix_compute_endpoint_repository_mounts_compute_endpoint_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_compute_endpoint_repository_mounts_compute_endpoint_id ON public.compute_endpoint_repository_mounts USING btree (compute_endpoint_id);


--
-- Name: ix_compute_endpoint_repository_mounts_workspace_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_compute_endpoint_repository_mounts_workspace_id ON public.compute_endpoint_repository_mounts USING btree (workspace_id);


--
-- Name: ix_compute_endpoints_compute_identity_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_compute_endpoints_compute_identity_id ON public.compute_endpoints USING btree (compute_identity_id);


--
-- Name: ix_compute_endpoints_compute_pool_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_compute_endpoints_compute_pool_id ON public.compute_endpoints USING btree (compute_pool_id);


--
-- Name: ix_compute_endpoints_enrolled_by_user_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_compute_endpoints_enrolled_by_user_id ON public.compute_endpoints USING btree (enrolled_by_user_id);


--
-- Name: ix_compute_endpoints_reservation_expires_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_compute_endpoints_reservation_expires_at ON public.compute_endpoints USING btree (reservation_expires_at);


--
-- Name: ix_compute_endpoints_runtime_lease; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_compute_endpoints_runtime_lease ON public.compute_endpoints USING btree (connection_lease_expires_at) WHERE (connection_generation IS NOT NULL);


--
-- Name: ix_compute_endpoints_status; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_compute_endpoints_status ON public.compute_endpoints USING btree (status);


--
-- Name: ix_compute_identities_compute_pool_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_compute_identities_compute_pool_id ON public.compute_identities USING btree (compute_pool_id);


--
-- Name: ix_compute_identities_created_by_user_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_compute_identities_created_by_user_id ON public.compute_identities USING btree (created_by_user_id);


--
-- Name: ix_compute_identities_status; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_compute_identities_status ON public.compute_identities USING btree (status);


--
-- Name: ix_compute_identity_tokens_identity_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_compute_identity_tokens_identity_id ON public.compute_identity_tokens USING btree (compute_identity_id);


--
-- Name: ix_compute_pools_lab_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_compute_pools_lab_id ON public.compute_pools USING btree (lab_id);


--
-- Name: ix_compute_pools_owner_user_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_compute_pools_owner_user_id ON public.compute_pools USING btree (owner_user_id);


--
-- Name: ix_compute_pools_scope; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_compute_pools_scope ON public.compute_pools USING btree (scope);


--
-- Name: ix_context_materialization_bindings_authoring_context_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_context_materialization_bindings_authoring_context_id ON public.context_materialization_bindings USING btree (authoring_context_id);


--
-- Name: ix_context_materialization_bindings_compute_endpoint_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_context_materialization_bindings_compute_endpoint_id ON public.context_materialization_bindings USING btree (compute_endpoint_id);


--
-- Name: ix_context_materialization_bindings_workspace_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_context_materialization_bindings_workspace_id ON public.context_materialization_bindings USING btree (workspace_id);


--
-- Name: ix_context_materialization_observations_authoring_context_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_context_materialization_observations_authoring_context_id ON public.context_materialization_observations USING btree (authoring_context_id);


--
-- Name: ix_context_materialization_observations_last_discovered_sha; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_context_materialization_observations_last_discovered_sha ON public.context_materialization_observations USING btree (last_discovered_sha);


--
-- Name: ix_core_control_idempotency_keys_created_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_core_control_idempotency_keys_created_at ON public.core_control_idempotency_keys USING btree (created_at);


--
-- Name: ix_core_control_idempotency_keys_run_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_core_control_idempotency_keys_run_id ON public.core_control_idempotency_keys USING btree (run_id);


--
-- Name: ix_credentials_lab_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_credentials_lab_id ON public.credentials USING btree (lab_id);


--
-- Name: ix_discovery_refresh_claims_context; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_discovery_refresh_claims_context ON public.authoring_context_discovery_refresh_claims USING btree (authoring_context_id);


--
-- Name: ix_discovery_refresh_claims_endpoint; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_discovery_refresh_claims_endpoint ON public.authoring_context_discovery_refresh_claims USING btree (compute_endpoint_id);


--
-- Name: ix_discovery_refresh_claims_expires; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_discovery_refresh_claims_expires ON public.authoring_context_discovery_refresh_claims USING btree (expires_at);


--
-- Name: ix_events_created_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_events_created_at ON public.events USING btree (created_at);


--
-- Name: ix_events_delivery_pending; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_events_delivery_pending ON public.events USING btree (run_id, run_sequence, id) WHERE (delivery_sequence IS NULL);


--
-- Name: ix_events_delivery_run_sequence; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_events_delivery_run_sequence ON public.events USING btree (run_id, run_sequence DESC) WHERE (delivery_sequence IS NOT NULL);


--
-- Name: ix_events_metric_series; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_events_metric_series ON public.events USING btree (run_id, execution_attempt_id, event_name, run_sequence DESC) WHERE ((event_type)::text = 'metric'::text);


--
-- Name: ix_events_run_event_name_sequence; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_events_run_event_name_sequence ON public.events USING btree (run_id, event_name, run_sequence);


--
-- Name: ix_events_run_event_type_sequence; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_events_run_event_type_sequence ON public.events USING btree (run_id, event_type, run_sequence);


--
-- Name: ix_execution_attempts_claimed_connection_generation; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_execution_attempts_claimed_connection_generation ON public.execution_attempts USING btree (claimed_connection_generation);


--
-- Name: ix_execution_attempts_compute_endpoint_backend_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_execution_attempts_compute_endpoint_backend_id ON public.execution_attempts USING btree (compute_endpoint_backend_id);


--
-- Name: ix_execution_attempts_compute_endpoint_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_execution_attempts_compute_endpoint_id ON public.execution_attempts USING btree (compute_endpoint_id);


--
-- Name: ix_execution_attempts_compute_pool_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_execution_attempts_compute_pool_id ON public.execution_attempts USING btree (compute_pool_id);


--
-- Name: ix_execution_attempts_dispatch_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_execution_attempts_dispatch_id ON public.execution_attempts USING btree (dispatch_id);


--
-- Name: ix_execution_attempts_effective_cache_key; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_execution_attempts_effective_cache_key ON public.execution_attempts USING btree (effective_cache_key);


--
-- Name: ix_execution_attempts_enqueued_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_execution_attempts_enqueued_at ON public.execution_attempts USING btree (enqueued_at);


--
-- Name: ix_execution_attempts_execution_backend; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_execution_attempts_execution_backend ON public.execution_attempts USING btree (execution_backend);


--
-- Name: ix_execution_attempts_execution_plan_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_execution_attempts_execution_plan_id ON public.execution_attempts USING btree (execution_plan_id);


--
-- Name: ix_execution_attempts_lease_expiry; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_execution_attempts_lease_expiry ON public.execution_attempts USING btree (status, lease_expires_at);


--
-- Name: ix_execution_attempts_node_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_execution_attempts_node_id ON public.execution_attempts USING btree (node_id);


--
-- Name: ix_execution_attempts_parent_attempt_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_execution_attempts_parent_attempt_id ON public.execution_attempts USING btree (parent_attempt_id);


--
-- Name: ix_execution_attempts_parent_node_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_execution_attempts_parent_node_id ON public.execution_attempts USING btree (parent_node_id);


--
-- Name: ix_execution_attempts_placement_queue; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_execution_attempts_placement_queue ON public.execution_attempts USING btree (compute_pool_id, status, priority, enqueued_at);


--
-- Name: ix_execution_attempts_priority; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_execution_attempts_priority ON public.execution_attempts USING btree (priority);


--
-- Name: ix_execution_attempts_queue_expires_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_execution_attempts_queue_expires_at ON public.execution_attempts USING btree (queue_expires_at);


--
-- Name: ix_execution_attempts_resolution; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_execution_attempts_resolution ON public.execution_attempts USING btree (resolution);


--
-- Name: ix_execution_attempts_run_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_execution_attempts_run_id ON public.execution_attempts USING btree (run_id);


--
-- Name: ix_execution_attempts_runtime_call_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_execution_attempts_runtime_call_id ON public.execution_attempts USING btree (runtime_call_id);


-- Name: ix_execution_attempts_status; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_execution_attempts_status ON public.execution_attempts USING btree (status);


--
-- Name: ix_execution_attempts_workspace_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_execution_attempts_workspace_id ON public.execution_attempts USING btree (workspace_id);


--
-- Name: ix_execution_outputs_content_hash; Type: INDEX; Schema: public; Owner: -
--



--
-- Name: ix_execution_outputs_created_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_execution_outputs_created_at ON public.execution_outputs USING btree (created_at);


--
-- Name: ix_execution_outputs_deleted_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_execution_outputs_deleted_at ON public.execution_outputs USING btree (deleted_at);


--
-- Name: ix_execution_outputs_delivery_kind; Type: INDEX; Schema: public; Owner: -
--



--
-- Name: ix_execution_outputs_effective_cache_key; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_execution_outputs_effective_cache_key ON public.execution_outputs USING btree (effective_cache_key);


--
-- Name: ix_execution_outputs_execution_attempt_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_execution_outputs_execution_attempt_id ON public.execution_outputs USING btree (execution_attempt_id);


--
-- Name: ix_execution_outputs_lab_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_execution_outputs_lab_id ON public.execution_outputs USING btree (lab_id);


--
-- Name: ix_execution_outputs_linked_artifact_id; Type: INDEX; Schema: public; Owner: -
--



--
-- Name: ix_execution_outputs_node_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_execution_outputs_node_id ON public.execution_outputs USING btree (node_id);


--
-- Name: ix_execution_outputs_output_name; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_execution_outputs_output_name ON public.execution_outputs USING btree (output_name);


--
-- Name: ix_execution_outputs_run_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_execution_outputs_run_id ON public.execution_outputs USING btree (run_id);


--
-- Name: ix_execution_outputs_source_execution_output_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_execution_outputs_source_execution_output_id ON public.execution_outputs USING btree (source_execution_output_id);


--
-- Name: ix_experiments_lab_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_experiments_lab_id ON public.experiments USING btree (lab_id);


--
-- Name: ix_experiments_parent_experiment_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_experiments_parent_experiment_id ON public.experiments USING btree (parent_experiment_id);


--
-- Name: ix_gate_firings_gate_sequence; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_gate_firings_gate_sequence ON public.gate_firings USING btree (gate_id, trigger_run_sequence);


--
-- Name: ix_gate_wake_targets_transcript_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_gate_wake_targets_transcript_id ON public.gate_wake_targets USING btree (transcript_id) WHERE (transcript_id IS NOT NULL);


--
-- Name: ix_gate_wake_targets_model_route_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_gate_wake_targets_model_route_id ON public.gate_wake_targets USING btree (model_route_id) WHERE (model_route_id IS NOT NULL);


--
-- Name: ix_gates_run_lifecycle; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_gates_run_lifecycle ON public.gates USING btree (run_id, active_from_sequence, retired_from_sequence);


--
-- Name: ix_identity_links_user_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_identity_links_user_id ON public.identity_links USING btree (user_id);


--
-- Name: ix_image_builds_commit_sha; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_image_builds_commit_sha ON public.image_builds USING btree (commit_sha);


--
-- Name: ix_image_builds_created_by; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_image_builds_created_by ON public.image_builds USING btree (created_by);


--
-- Name: ix_image_builds_fingerprint_mode; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_image_builds_fingerprint_mode ON public.image_builds USING btree (fingerprint_mode);


--
-- Name: ix_image_builds_image_fingerprint; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_image_builds_image_fingerprint ON public.image_builds USING btree (image_fingerprint);


--
-- Name: ix_image_builds_image_spec_hash; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_image_builds_image_spec_hash ON public.image_builds USING btree (image_spec_hash);


--
-- Name: ix_image_builds_lab_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_image_builds_lab_id ON public.image_builds USING btree (lab_id);


--
-- Name: ix_image_builds_lab_status_created; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_image_builds_lab_status_created ON public.image_builds USING btree (lab_id, status, created_at);


--
-- Name: ix_image_builds_mutation_claim_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_image_builds_mutation_claim_id ON public.image_builds USING btree (mutation_claim_id);


--
-- Name: ix_image_builds_repo_commit; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_image_builds_repo_commit ON public.image_builds USING btree (lab_id, repo_url, commit_sha);


--
-- Name: ix_image_builds_repo_url; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_image_builds_repo_url ON public.image_builds USING btree (repo_url);


--
-- Name: ix_image_builds_status; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_image_builds_status ON public.image_builds USING btree (status);


--
-- Name: ix_image_versions_commit_sha; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_image_versions_commit_sha ON public.image_versions USING btree (commit_sha);


--
-- Name: ix_image_versions_created_by; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_image_versions_created_by ON public.image_versions USING btree (created_by);


--
-- Name: ix_image_versions_fingerprint; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_image_versions_fingerprint ON public.image_versions USING btree (lab_id, repo_url, image_spec_hash, fingerprint_mode, image_fingerprint);


--
-- Name: ix_image_versions_fingerprint_mode; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_image_versions_fingerprint_mode ON public.image_versions USING btree (fingerprint_mode);


--
-- Name: ix_image_versions_image_fingerprint; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_image_versions_image_fingerprint ON public.image_versions USING btree (image_fingerprint);


--
-- Name: ix_image_versions_image_spec_hash; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_image_versions_image_spec_hash ON public.image_versions USING btree (image_spec_hash);


--
-- Name: ix_image_versions_lab_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_image_versions_lab_id ON public.image_versions USING btree (lab_id);


--
-- Name: ix_image_versions_repo_commit; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_image_versions_repo_commit ON public.image_versions USING btree (lab_id, repo_url, commit_sha);


--
-- Name: ix_image_versions_repo_url; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_image_versions_repo_url ON public.image_versions USING btree (repo_url);


--
-- Name: ix_inference_connections_effective; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_inference_connections_effective ON public.inference_connections USING btree (scope, team_id, is_active, created_at DESC, id DESC);


--
-- Name: ix_inference_connections_team_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_inference_connections_team_id ON public.inference_connections USING btree (team_id) WHERE (team_id IS NOT NULL);


--
-- Name: ix_interactive_connection_leases_expires_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_interactive_connection_leases_expires_at ON public.interactive_connection_leases USING btree (expires_at);


--
-- Name: ix_lab_members_lab_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_lab_members_lab_id ON public.lab_members USING btree (lab_id);


--
-- Name: ix_lab_members_user_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_lab_members_user_id ON public.lab_members USING btree (user_id);


--
-- Name: ix_labs_creator_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_labs_creator_id ON public.labs USING btree (creator_id);


--
-- Name: ix_labs_slug; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX ix_labs_slug ON public.labs USING btree (slug);


--
-- Name: ix_labs_team_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_labs_team_id ON public.labs USING btree (team_id);


--
-- Name: ix_live_discovery_payloads_updated; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_live_discovery_payloads_updated ON public.live_discovery_payloads USING btree (updated_at);


--
-- Name: ix_live_event_transport_created; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_live_event_transport_created ON public.live_event_transport USING btree (created_at);


--
-- Name: ix_managed_artifact_blobs_content_hash; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_managed_artifact_blobs_content_hash ON public.managed_artifact_blobs USING btree (content_hash);


--
-- Name: ix_managed_artifact_blobs_lab_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_managed_artifact_blobs_lab_id ON public.managed_artifact_blobs USING btree (lab_id);


--
-- Name: ix_managed_storage_deletions_due; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_managed_storage_deletions_due ON public.managed_storage_deletions USING btree (not_before, created_at, id);


--
-- Name: ix_model_routes_connection_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_model_routes_connection_id ON public.model_routes USING btree (inference_connection_id);


--
-- Name: ix_model_routes_effective; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_model_routes_effective ON public.model_routes USING btree (is_active, sort_order, model_id, id);


--
-- Name: ix_model_routes_model_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_model_routes_model_id ON public.model_routes USING btree (model_id);


--
-- Name: ix_models_active_sort; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_models_active_sort ON public.models USING btree (is_active, sort_order, label, id);


--
-- Name: ix_models_team_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_models_team_id ON public.models USING btree (team_id) WHERE (team_id IS NOT NULL);


--
-- Name: ix_overlay_inspectors_attachment_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_overlay_inspectors_attachment_id ON public.overlay_inspectors USING btree (attachment_id);


--
-- Name: ix_overlay_inspectors_source_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_overlay_inspectors_source_id ON public.overlay_inspectors USING btree (source_id);


--
-- Name: ix_overlay_inspectors_workspace_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_overlay_inspectors_workspace_id ON public.overlay_inspectors USING btree (workspace_id);


--
-- Name: ix_provider_connection_secret_versions_provider_connection_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_provider_connection_secret_versions_provider_connection_id ON public.provider_connection_secret_versions USING btree (provider_connection_id);


--
-- Name: ix_provider_connections_active_secret_version_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_provider_connections_active_secret_version_id ON public.provider_connections USING btree (active_secret_version_id);


--
-- Name: ix_provider_connections_lab_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_provider_connections_lab_id ON public.provider_connections USING btree (lab_id);


--
-- Name: ix_provider_connections_provider_type; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_provider_connections_provider_type ON public.provider_connections USING btree (provider_type);


--
-- Name: ix_published_branch_heads_branch_name; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_published_branch_heads_branch_name ON public.published_branch_heads USING btree (branch_name);


--
-- Name: ix_published_branch_heads_commit_sha; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_published_branch_heads_commit_sha ON public.published_branch_heads USING btree (commit_sha);


--
-- Name: ix_published_branch_heads_lab_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_published_branch_heads_lab_id ON public.published_branch_heads USING btree (lab_id);


--
-- Name: ix_published_branch_heads_repo_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_published_branch_heads_repo_id ON public.published_branch_heads USING btree (repo_id);


--
-- Name: ix_published_snapshots_commit_sha; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_published_snapshots_commit_sha ON public.published_snapshots USING btree (commit_sha);


--
-- Name: ix_published_snapshots_lab_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_published_snapshots_lab_id ON public.published_snapshots USING btree (lab_id);


--
-- Name: ix_published_snapshots_repo_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_published_snapshots_repo_id ON public.published_snapshots USING btree (repo_id);


--
-- Name: ix_refresh_tokens_token_hash; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_refresh_tokens_token_hash ON public.refresh_tokens USING btree (token_hash);


--
-- Name: ix_run_event_heads_policy_pending; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_run_event_heads_policy_pending ON public.run_event_heads USING btree (updated_at, run_id) WHERE policy_pending;


--
-- Name: ix_run_input_lineage_artifact_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_run_input_lineage_artifact_id ON public.run_input_lineage USING btree (artifact_id);


--
-- Name: ix_run_input_lineage_source_execution_output_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_run_input_lineage_source_execution_output_id ON public.run_input_lineage USING btree (source_execution_output_id);


--
-- Name: ix_run_policy_state_retry; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_run_policy_state_retry ON public.run_policy_state USING btree (retry_after, updated_at, run_id);


--
-- Name: ix_run_profiles_lab_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_run_profiles_lab_id ON public.run_profiles USING btree (lab_id);


--
-- Name: ix_run_wake_transcript_seeds_principal; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_run_wake_transcript_seeds_principal ON public.run_wake_transcript_seeds USING btree (principal_user_id);


--
-- Name: ix_runs_created_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_runs_created_at ON public.runs USING btree (created_at);


--
-- Name: ix_runs_experiment_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_runs_experiment_id ON public.runs USING btree (experiment_id);


--
-- Name: ix_runs_lab_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_runs_lab_id ON public.runs USING btree (lab_id);


--
-- Name: ix_runs_launch_session_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_runs_launch_session_id ON public.runs USING btree (launch_session_id);


--
-- Name: ix_runs_launch_transcript_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_runs_launch_transcript_id ON public.runs USING btree (launch_transcript_id);


--
-- Name: ix_runs_parent_run_node; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_runs_parent_run_node ON public.runs USING btree (parent_run_id, parent_node_id) WHERE (parent_run_id IS NOT NULL);


--
-- Name: ix_runs_status; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_runs_status ON public.runs USING btree (status);


--
-- Name: ix_runs_workflow_key; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_runs_workflow_key ON public.runs USING btree (workflow_key);


--
-- Name: ix_runtime_call_inputs_artifact_id; Type: INDEX; Schema: public; Owner: -
--




--
-- Name: ix_runtime_call_inputs_source_execution_output_id; Type: INDEX; Schema: public; Owner: -
--




--
-- Name: ix_runtime_call_inputs_upload_id; Type: INDEX; Schema: public; Owner: -
--




--
-- Name: ix_runtime_call_outputs_execution_output_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_runtime_call_outputs_execution_output_id ON public.runtime_call_outputs USING btree (execution_output_id);


--
-- Name: ix_runtime_calls_parent_execution_attempt_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_runtime_calls_parent_execution_attempt_id ON public.runtime_calls USING btree (parent_execution_attempt_id);


--
-- Name: ix_runtime_calls_reconcile; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_runtime_calls_reconcile ON public.runtime_calls USING btree (run_id, updated_at, id) WHERE ((state)::text = ANY (ARRAY['pending'::text, 'running'::text]));


--
-- Name: ix_session_attachment_initialization_intents_projection; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_attachment_initialization_intents_projection ON public.session_attachment_initialization_intents USING btree (status, command_id) WHERE ((status)::text = 'dispatching'::text);


--
-- Name: ix_session_attachment_mutation_claims_attachment_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_attachment_mutation_claims_attachment_id ON public.session_attachment_mutation_claims USING btree (attachment_id);


--
-- Name: ix_session_attachment_mutation_claims_authoring_context_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_attachment_mutation_claims_authoring_context_id ON public.session_attachment_mutation_claims USING btree (authoring_context_id);


--
-- Name: ix_session_attachment_mutation_claims_live; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_attachment_mutation_claims_live ON public.session_attachment_mutation_claims USING btree (session_id, lease_expires_at) WHERE ((status)::text = 'active'::text);


--
-- Name: ix_session_attachment_mutation_claims_user_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_attachment_mutation_claims_user_id ON public.session_attachment_mutation_claims USING btree (user_id);


--
-- Name: ix_session_attachment_placement_intents_attachment_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_attachment_placement_intents_attachment_id ON public.session_attachment_placement_intents USING btree (attachment_id);


--
-- Name: ix_session_attachment_placement_intents_authoring_compute_pool_; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_attachment_placement_intents_authoring_compute_pool_ ON public.session_attachment_placement_intents USING btree (authoring_compute_pool_id);


--
-- Name: ix_session_attachment_placement_intents_authoring_context_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_attachment_placement_intents_authoring_context_id ON public.session_attachment_placement_intents USING btree (authoring_context_id);


--
-- Name: ix_session_attachment_placement_intents_user_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_attachment_placement_intents_user_id ON public.session_attachment_placement_intents USING btree (user_id);


--
-- Name: ix_session_attachments_preferred_compute_endpoint_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_attachments_preferred_compute_endpoint_id ON public.session_attachments USING btree (preferred_compute_endpoint_id);


--
-- Name: ix_session_attachments_selected_authoring_context_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_attachments_selected_authoring_context_id ON public.session_attachments USING btree (selected_authoring_context_id);


--
-- Name: ix_session_attachments_session_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_attachments_session_id ON public.session_attachments USING btree (session_id);


--
-- Name: ix_session_attachments_user_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_attachments_user_id ON public.session_attachments USING btree (user_id);


--
-- Name: ix_session_attachments_workspace_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_attachments_workspace_id ON public.session_attachments USING btree (workspace_id);


--
-- Name: ix_session_directives_coalescing_key; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_directives_coalescing_key ON public.session_directives USING btree (coalescing_key);


--
-- Name: ix_session_directives_kind; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_directives_kind ON public.session_directives USING btree (kind);


--
-- Name: ix_session_directives_source_run_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_directives_source_run_id ON public.session_directives USING btree (source_run_id);


--
-- Name: ix_session_directives_status; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_directives_status ON public.session_directives USING btree (status);


--
-- Name: ix_session_directives_transcript_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_directives_transcript_id ON public.session_directives USING btree (transcript_id);

CREATE INDEX ix_session_directives_pending_candidates
    ON public.session_directives (transcript_id, kind, created_at, id)
    WHERE status = 'pending';


--
-- Name: ix_session_events_directive_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_events_directive_id ON public.session_events USING btree (directive_id);


--
-- Name: ix_session_events_kind; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_events_kind ON public.session_events USING btree (kind);


--
-- Name: ix_session_events_pending_request_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_events_pending_request_id ON public.session_events USING btree (pending_request_id);


--
-- Name: ix_session_events_transcript_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_events_transcript_id ON public.session_events USING btree (transcript_id);


--
-- Name: ix_session_events_turn_call_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_events_turn_call_id ON public.session_events USING btree (turn_call_id);


--
-- Name: ix_session_events_turn_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_events_turn_id ON public.session_events USING btree (turn_id);


--
-- Name: ix_session_pending_requests_kind; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_pending_requests_kind ON public.session_pending_requests USING btree (kind);


--
-- Name: ix_session_pending_requests_request_id; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX ix_session_pending_requests_request_id ON public.session_pending_requests USING btree (request_id);


--
-- Name: ix_session_pending_requests_state; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_pending_requests_state ON public.session_pending_requests USING btree (state);


--
-- Name: ix_session_pending_requests_turn_call_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_pending_requests_turn_call_id ON public.session_pending_requests USING btree (turn_call_id);


--
-- Name: ix_session_pending_requests_turn_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_pending_requests_turn_id ON public.session_pending_requests USING btree (turn_id);


--
-- Name: ix_session_process_sessions_attachment_state; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_process_sessions_attachment_state ON public.session_process_sessions USING btree (attachment_id, state);


--
-- Name: ix_session_process_sessions_endpoint; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_process_sessions_endpoint ON public.session_process_sessions USING btree (compute_endpoint_id, state);


--
-- Name: ix_session_process_sessions_session_state; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_process_sessions_session_state ON public.session_process_sessions USING btree (session_id, state);


--
-- Name: ix_session_process_sessions_transcript; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_process_sessions_transcript ON public.session_process_sessions USING btree (transcript_id, created_at);


--
-- Name: ix_session_stream_events_created_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_stream_events_created_at ON public.session_stream_events USING btree (created_at);


--
-- Name: ix_session_transcript_items_kind; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_transcript_items_kind ON public.session_transcript_items USING btree (kind);


--
-- Name: ix_session_transcript_items_pending_request_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_transcript_items_pending_request_id ON public.session_transcript_items USING btree (pending_request_id);


--
-- Name: ix_session_transcript_items_session_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_transcript_items_session_id ON public.session_transcript_items USING btree (session_id);


--
-- Name: ix_session_transcript_items_source_event_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_transcript_items_source_event_id ON public.session_transcript_items USING btree (source_event_id);


--
-- Name: ix_session_transcript_items_transcript_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_transcript_items_transcript_id ON public.session_transcript_items USING btree (transcript_id);


--
-- Name: ix_session_transcript_items_turn_call_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_transcript_items_turn_call_id ON public.session_transcript_items USING btree (turn_call_id);


--
-- Name: ix_session_transcript_items_turn_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_transcript_items_turn_id ON public.session_transcript_items USING btree (turn_id);


--
-- Name: ix_session_transcript_runtime_claims_team_lease; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_transcript_runtime_claims_team_lease ON public.session_transcript_runtime_claims USING btree (team_id, lease_expires_at);


--
-- Name: ix_session_transcripts_active_by_session; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_transcripts_active_by_session ON public.session_transcripts USING btree (session_id, user_id, ended_at, created_at);


--
-- Name: ix_session_transcripts_model_route_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_transcripts_model_route_id ON public.session_transcripts USING btree (model_route_id);


--
-- Name: ix_session_transcripts_session_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_transcripts_session_id ON public.session_transcripts USING btree (session_id);


--
-- Name: ix_session_transcripts_status; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_transcripts_status ON public.session_transcripts USING btree (status);


--
-- Name: ix_session_transcripts_user_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_transcripts_user_id ON public.session_transcripts USING btree (user_id);


--
-- Name: ix_session_transcripts_visible_by_session; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_transcripts_visible_by_session ON public.session_transcripts USING btree (session_id, user_id, created_at DESC, id DESC) WHERE ((visible = true) AND (ended_at IS NULL));


--
-- Name: ix_session_turn_calls_state; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_turn_calls_state ON public.session_turn_calls USING btree (state);


--
-- Name: ix_session_turn_calls_tool_name; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_turn_calls_tool_name ON public.session_turn_calls USING btree (tool_name);


--
-- Name: ix_session_turn_calls_tool_use_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_turn_calls_tool_use_id ON public.session_turn_calls USING btree (tool_use_id);


--
-- Name: ix_session_turn_calls_turn_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_turn_calls_turn_id ON public.session_turn_calls USING btree (turn_id);


--
-- Name: ix_session_turns_inference_connection_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_turns_inference_connection_id ON public.session_turns USING btree (inference_connection_id);


--
-- Name: ix_session_turns_model_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_turns_model_id ON public.session_turns USING btree (model_id);


--
-- Name: ix_session_turns_model_route_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_turns_model_route_id ON public.session_turns USING btree (model_route_id);


--
-- Name: ix_session_turns_session_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_turns_session_id ON public.session_turns USING btree (session_id);


--
-- Name: ix_session_turns_source_directive_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_turns_source_directive_id ON public.session_turns USING btree (source_directive_id);


--
-- Name: ix_session_turns_transcript_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_turns_transcript_id ON public.session_turns USING btree (transcript_id);


--
-- Name: ix_session_turns_usage_recovery; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_turns_usage_recovery ON public.session_turns USING btree (usage_metered_at, budget_status, created_at) WHERE ((usage_metered_at IS NULL) OR ((budget_status)::text = ANY ((ARRAY['pending'::character varying, 'processing'::character varying])::text[])));


--
-- Name: ix_session_user_states_authoring_compute_pool_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_user_states_authoring_compute_pool_id ON public.session_user_states USING btree (authoring_compute_pool_id);


--
-- Name: ix_session_user_states_user_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_session_user_states_user_id ON public.session_user_states USING btree (user_id);


--
-- Name: ix_team_invites_pending_seats; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_team_invites_pending_seats ON public.team_invites USING btree (team_id, expires_at) WHERE ((status)::text = 'pending'::text);


--
-- Name: ix_team_invites_team_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_team_invites_team_id ON public.team_invites USING btree (team_id);


--
-- Name: ix_team_invites_token; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX ix_team_invites_token ON public.team_invites USING btree (token);


--
-- Name: ix_team_members_team_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_team_members_team_id ON public.team_members USING btree (team_id);


--
-- Name: ix_team_members_user_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_team_members_user_id ON public.team_members USING btree (user_id);


--
-- Name: ix_team_storage_usage_team_id; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX ix_team_storage_usage_team_id ON public.team_storage_usage USING btree (team_id);


--
-- Name: ix_teams_slug; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX ix_teams_slug ON public.teams USING btree (slug);


--
-- Name: ix_usage_ledger_budget_recovery; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_usage_ledger_budget_recovery ON public.usage_ledger USING btree (usage_budget_status, created_at) WHERE ((usage_identity IS NOT NULL) AND ((usage_budget_status)::text = ANY ((ARRAY['pending'::character varying, 'processing'::character varying])::text[])));


--
-- Name: ix_usage_ledger_inference_connection_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_usage_ledger_inference_connection_id ON public.usage_ledger USING btree (inference_connection_id);


--
-- Name: ix_usage_ledger_model_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_usage_ledger_model_id ON public.usage_ledger USING btree (model_id);


--
-- Name: ix_usage_ledger_model_route_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_usage_ledger_model_route_id ON public.usage_ledger USING btree (model_route_id);


--
-- Name: ix_usage_ledger_team_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_usage_ledger_team_id ON public.usage_ledger USING btree (team_id);


--
-- Name: ix_usage_ledger_user_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_usage_ledger_user_id ON public.usage_ledger USING btree (user_id);


--
-- Name: ix_users_email; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX ix_users_email ON public.users USING btree (email);


--
-- Name: ix_users_personal_team_id; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX ix_users_personal_team_id ON public.users USING btree (personal_team_id);


--
-- Name: ix_users_selected_team_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_users_selected_team_id ON public.users USING btree (selected_team_id);


--
-- Name: ix_workspaces_lab_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_workspaces_lab_id ON public.workspaces USING btree (lab_id);


--
-- Name: ix_workspaces_repo_url; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_workspaces_repo_url ON public.workspaces USING btree (repo_url);


--
-- Name: uq_compute_endpoints_endpoint_instance_id; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_compute_endpoints_endpoint_instance_id ON public.compute_endpoints USING btree (endpoint_instance_id);


--
-- Name: uq_compute_endpoints_identity_launch_id; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_compute_endpoints_identity_launch_id ON public.compute_endpoints USING btree (compute_identity_id, launch_id) WHERE (compute_identity_id IS NOT NULL);


--
-- Name: uq_compute_endpoints_interactive_launch_id; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_compute_endpoints_interactive_launch_id ON public.compute_endpoints USING btree (compute_pool_id, enrolled_by_user_id, launch_id) WHERE (compute_identity_id IS NULL);


--
-- Name: uq_compute_identity_tokens_active_identity; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_compute_identity_tokens_active_identity ON public.compute_identity_tokens USING btree (compute_identity_id) WHERE (revoked_at IS NULL);


--
-- Name: uq_compute_pools_lab_name; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_compute_pools_lab_name ON public.compute_pools USING btree (lab_id, name) WHERE (((scope)::text = 'lab'::text) AND (retired_at IS NULL));


--
-- Name: uq_compute_pools_personal_name; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_compute_pools_personal_name ON public.compute_pools USING btree (lab_id, owner_user_id, name) WHERE (((scope)::text = 'personal'::text) AND (retired_at IS NULL));


--
-- Name: uq_context_materialization_bindings_active_context_endpoint; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_context_materialization_bindings_active_context_endpoint ON public.context_materialization_bindings USING btree (authoring_context_id, compute_endpoint_id) WHERE (((binding_state)::text = 'active'::text) AND (released_at IS NULL));


--
-- Name: uq_context_materialization_bindings_active_endpoint_path; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_context_materialization_bindings_active_endpoint_path ON public.context_materialization_bindings USING btree (compute_endpoint_id, materialized_path) WHERE (((binding_state)::text = 'active'::text) AND (released_at IS NULL));


--
-- Name: uq_context_materialization_bindings_active_repository_root; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_context_materialization_bindings_active_repository_root ON public.context_materialization_bindings USING btree (compute_endpoint_id, workspace_id) WHERE (((binding_kind)::text = 'repository_root'::text) AND ((binding_state)::text = 'active'::text) AND (released_at IS NULL));


--
-- Name: uq_inference_connections_bootstrap_key; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_inference_connections_bootstrap_key ON public.inference_connections USING btree (bootstrap_key) WHERE (bootstrap_key IS NOT NULL);


--
-- Name: uq_inference_connections_team_name; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_inference_connections_team_name ON public.inference_connections USING btree (team_id, lower((name)::text)) WHERE ((scope)::text = 'team'::text);


--
-- Name: uq_model_routes_bootstrap_key; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_model_routes_bootstrap_key ON public.model_routes USING btree (bootstrap_key) WHERE (bootstrap_key IS NOT NULL);


--
-- Name: uq_model_routes_active_connection_model; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_model_routes_active_connection_model ON public.model_routes USING btree (inference_connection_id, model_id) WHERE (is_active = true);


--
-- Name: uq_models_bootstrap_key; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_models_lab_key ON public.models (lab_id, model_key) WHERE scope = 'lab';

CREATE UNIQUE INDEX uq_models_bootstrap_key ON public.models USING btree (bootstrap_key) WHERE (bootstrap_key IS NOT NULL);


--
-- Name: uq_models_installation_key; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_models_installation_key ON public.models USING btree (model_key) WHERE ((scope)::text = 'installation'::text);


--
-- Name: uq_models_team_key; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_models_team_key ON public.models USING btree (team_id, model_key) WHERE ((scope)::text = 'team'::text);


--
-- Name: uq_session_attachment_initialization_intents_live_selection; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_session_attachment_initialization_intents_live_selection ON public.session_attachment_initialization_intents USING btree (attachment_id, user_id) WHERE ((status)::text = 'dispatching'::text);


--
-- Name: uq_session_attachment_mutation_claims_active_attachment; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_session_attachment_mutation_claims_active_attachment ON public.session_attachment_mutation_claims USING btree (attachment_id) WHERE ((status)::text = 'active'::text);


--
-- Name: uq_session_attachment_mutation_claims_active_publication; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_session_attachment_mutation_claims_active_publication ON public.session_attachment_mutation_claims USING btree (authoring_context_id) WHERE (status = 'active' AND reserves_publication);


--
-- Name: uq_session_attachment_placement_intents_live_selection; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_session_attachment_placement_intents_live_selection ON public.session_attachment_placement_intents USING btree (attachment_id, user_id) WHERE ((status)::text = ANY (ARRAY['pending'::text, 'dispatching'::text]));


--
-- Name: uq_session_model_delivery_source_event; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_session_model_delivery_source_event ON public.session_transcript_items USING btree (transcript_id, source_event_id) WHERE ((visible_to_model = true) AND (source_event_id IS NOT NULL));


--
-- Name: ux_execution_outputs_run_output_name; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX ux_execution_outputs_run_output_name ON public.execution_outputs USING btree (run_id, output_name) WHERE ((owner_kind)::text = 'run'::text);


--
-- Name: session_pending_requests notify_session_pending_request_receipt_change; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER notify_session_pending_request_receipt_change AFTER INSERT OR DELETE OR UPDATE ON public.session_pending_requests FOR EACH ROW EXECUTE FUNCTION public.notify_session_pending_request_receipt_change();


--
-- Name: session_turns notify_session_turn_receipt_change; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER notify_session_turn_receipt_change AFTER INSERT OR DELETE OR UPDATE ON public.session_turns FOR EACH ROW EXECUTE FUNCTION public.notify_session_turn_receipt_change();


--
-- Name: session_directives project_session_transcript_pending_directives; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER project_session_transcript_pending_directives AFTER INSERT OR DELETE OR UPDATE ON public.session_directives FOR EACH ROW EXECUTE FUNCTION public.project_session_transcript_pending_directives();


--
-- Name: gates protect_gate_definition_immutability; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER protect_gate_definition_immutability BEFORE UPDATE ON public.gates FOR EACH ROW EXECUTE FUNCTION public.protect_gate_definition_immutability();


--
-- Name: gate_wake_targets protect_gate_wake_target_resolution; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER protect_gate_wake_target_resolution BEFORE UPDATE ON public.gate_wake_targets FOR EACH ROW EXECUTE FUNCTION public.protect_gate_wake_target_resolution();


--
-- Name: artifact_uploads artifact_uploads_artifact_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.artifact_uploads
    ADD CONSTRAINT artifact_uploads_artifact_id_fkey FOREIGN KEY (artifact_id) REFERENCES public.artifacts(id) ON DELETE SET NULL;


--
-- Name: artifact_uploads artifact_uploads_lab_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.artifact_uploads
    ADD CONSTRAINT artifact_uploads_lab_id_fkey FOREIGN KEY (lab_id) REFERENCES public.labs(id) ON DELETE CASCADE;


--
-- Name: artifacts artifacts_created_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.artifacts
    ADD CONSTRAINT artifacts_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.users(id);


--
-- Name: artifacts artifacts_lab_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.artifacts
    ADD CONSTRAINT artifacts_lab_id_fkey FOREIGN KEY (lab_id) REFERENCES public.labs(id) ON DELETE CASCADE;


--
-- Name: artifacts artifacts_provider_connection_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.artifacts
    ADD CONSTRAINT artifacts_provider_connection_id_fkey FOREIGN KEY (provider_connection_id) REFERENCES public.provider_connections(id) ON DELETE SET NULL;


--
-- Name: artifacts artifacts_run_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

-- Producer identity is provenance; referenced values can outlive their producing run.


--
-- Name: athena_sessions athena_sessions_created_by_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.athena_sessions
    ADD CONSTRAINT athena_sessions_created_by_user_id_fkey FOREIGN KEY (created_by_user_id) REFERENCES public.users(id) ON DELETE SET NULL;


--
-- Name: athena_sessions athena_sessions_lab_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.athena_sessions
    ADD CONSTRAINT athena_sessions_lab_id_fkey FOREIGN KEY (lab_id) REFERENCES public.labs(id) ON DELETE CASCADE;


--
-- Name: audit_logs audit_logs_lab_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.audit_logs
    ADD CONSTRAINT audit_logs_lab_id_fkey FOREIGN KEY (lab_id) REFERENCES public.labs(id) ON DELETE SET NULL;


--
-- Name: audit_logs audit_logs_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.audit_logs
    ADD CONSTRAINT audit_logs_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id);


--
-- Name: authoring_context_verification_states authoring_context_verification_states_authoring_context_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.authoring_context_verification_states
    ADD CONSTRAINT authoring_context_verification_states_authoring_context_id_fkey FOREIGN KEY (authoring_context_id) REFERENCES public.authoring_contexts(id) ON DELETE CASCADE;


--
-- Name: authoring_contexts authoring_contexts_lab_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.authoring_contexts
    ADD CONSTRAINT authoring_contexts_lab_id_fkey FOREIGN KEY (lab_id) REFERENCES public.labs(id) ON DELETE CASCADE;


--
-- Name: authoring_contexts authoring_contexts_workspace_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.authoring_contexts
    ADD CONSTRAINT authoring_contexts_workspace_id_fkey FOREIGN KEY (workspace_id) REFERENCES public.workspaces(id) ON DELETE CASCADE;


--
-- Name: code_bundle_uploads code_bundle_uploads_code_bundle_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.code_bundle_uploads
    ADD CONSTRAINT code_bundle_uploads_code_bundle_id_fkey FOREIGN KEY (code_bundle_id) REFERENCES public.code_bundles(id) ON DELETE SET NULL;


--
-- Name: code_bundle_uploads code_bundle_uploads_created_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.code_bundle_uploads
    ADD CONSTRAINT code_bundle_uploads_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.users(id) ON DELETE SET NULL;


--
-- Name: code_bundle_uploads code_bundle_uploads_lab_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.code_bundle_uploads
    ADD CONSTRAINT code_bundle_uploads_lab_id_fkey FOREIGN KEY (lab_id) REFERENCES public.labs(id) ON DELETE CASCADE;


--
-- Name: code_bundles code_bundles_lab_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.code_bundles
    ADD CONSTRAINT code_bundles_lab_id_fkey FOREIGN KEY (lab_id) REFERENCES public.labs(id) ON DELETE CASCADE;


--
-- Name: compiled_execution_plans compiled_execution_plans_run_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compiled_execution_plans
    ADD CONSTRAINT compiled_execution_plans_run_id_fkey FOREIGN KEY (run_id) REFERENCES public.runs(id) ON DELETE CASCADE;


--
-- Name: compute_endpoint_backend_reconciliation_queue compute_endpoint_backend_reconciliation_queue_backend_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_endpoint_backend_reconciliation_queue
    ADD CONSTRAINT compute_endpoint_backend_reconciliation_queue_backend_id_fkey FOREIGN KEY (compute_endpoint_backend_id) REFERENCES public.compute_endpoint_backends(id) ON DELETE CASCADE;


--
-- Name: compute_endpoint_backend_reconciliation_queue compute_endpoint_backend_reconciliation_queue_compute_endpoint_; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_endpoint_backend_reconciliation_queue
    ADD CONSTRAINT compute_endpoint_backend_reconciliation_queue_compute_endpoint_ FOREIGN KEY (compute_endpoint_id) REFERENCES public.compute_endpoints(id) ON DELETE CASCADE;


--
-- Name: compute_endpoint_backends compute_endpoint_backends_compute_endpoint_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_endpoint_backends
    ADD CONSTRAINT compute_endpoint_backends_compute_endpoint_id_fkey FOREIGN KEY (compute_endpoint_id) REFERENCES public.compute_endpoints(id) ON DELETE CASCADE;


--
-- Name: compute_endpoint_credentials compute_endpoint_credentials_endpoint_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_endpoint_credentials
    ADD CONSTRAINT compute_endpoint_credentials_endpoint_id_fkey FOREIGN KEY (compute_endpoint_id) REFERENCES public.compute_endpoints(id) ON DELETE CASCADE;


--
-- Name: compute_endpoint_credentials compute_endpoint_credentials_replaced_by_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_endpoint_credentials
    ADD CONSTRAINT compute_endpoint_credentials_replaced_by_id_fkey FOREIGN KEY (replaced_by_id) REFERENCES public.compute_endpoint_credentials(id);


--
-- Name: compute_endpoint_outbound_commands compute_endpoint_outbound_commands_compute_endpoint_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_endpoint_outbound_commands
    ADD CONSTRAINT compute_endpoint_outbound_commands_compute_endpoint_id_fkey FOREIGN KEY (compute_endpoint_id) REFERENCES public.compute_endpoints(id) ON DELETE CASCADE;


--
-- Name: compute_endpoint_repository_mounts compute_endpoint_repository_mounts_compute_endpoint_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_endpoint_repository_mounts
    ADD CONSTRAINT compute_endpoint_repository_mounts_compute_endpoint_id_fkey FOREIGN KEY (compute_endpoint_id) REFERENCES public.compute_endpoints(id) ON DELETE CASCADE;


--
-- Name: compute_endpoint_repository_mounts compute_endpoint_repository_mounts_workspace_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_endpoint_repository_mounts
    ADD CONSTRAINT compute_endpoint_repository_mounts_workspace_id_fkey FOREIGN KEY (workspace_id) REFERENCES public.workspaces(id) ON DELETE CASCADE;


--
-- Name: compute_endpoints compute_endpoints_compute_pool_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_endpoints
    ADD CONSTRAINT compute_endpoints_compute_pool_id_fkey FOREIGN KEY (compute_pool_id) REFERENCES public.compute_pools(id) ON DELETE CASCADE;


--
-- Name: compute_endpoints compute_endpoints_enrolled_by_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_endpoints
    ADD CONSTRAINT compute_endpoints_enrolled_by_user_id_fkey FOREIGN KEY (enrolled_by_user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: compute_endpoints compute_endpoints_identity_pool_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_endpoints
    ADD CONSTRAINT compute_endpoints_identity_pool_fkey FOREIGN KEY (compute_identity_id, compute_pool_id) REFERENCES public.compute_identities(id, compute_pool_id);


--
-- Name: compute_identities compute_identities_compute_pool_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_identities
    ADD CONSTRAINT compute_identities_compute_pool_id_fkey FOREIGN KEY (compute_pool_id) REFERENCES public.compute_pools(id) ON DELETE CASCADE;


--
-- Name: compute_identities compute_identities_created_by_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_identities
    ADD CONSTRAINT compute_identities_created_by_user_id_fkey FOREIGN KEY (created_by_user_id) REFERENCES public.users(id) ON DELETE SET NULL;


--
-- Name: compute_identity_tokens compute_identity_tokens_identity_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_identity_tokens
    ADD CONSTRAINT compute_identity_tokens_identity_id_fkey FOREIGN KEY (compute_identity_id) REFERENCES public.compute_identities(id) ON DELETE CASCADE;


--
-- Name: compute_pools compute_pools_lab_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_pools
    ADD CONSTRAINT compute_pools_lab_id_fkey FOREIGN KEY (lab_id) REFERENCES public.labs(id) ON DELETE CASCADE;


--
-- Name: compute_pools compute_pools_owner_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.compute_pools
    ADD CONSTRAINT compute_pools_owner_user_id_fkey FOREIGN KEY (owner_user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: context_materialization_bindings context_materialization_bindings_authoring_context_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.context_materialization_bindings
    ADD CONSTRAINT context_materialization_bindings_authoring_context_id_fkey FOREIGN KEY (authoring_context_id) REFERENCES public.authoring_contexts(id) ON DELETE CASCADE;


--
-- Name: context_materialization_bindings context_materialization_bindings_compute_endpoint_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.context_materialization_bindings
    ADD CONSTRAINT context_materialization_bindings_compute_endpoint_id_fkey FOREIGN KEY (compute_endpoint_id) REFERENCES public.compute_endpoints(id) ON DELETE CASCADE;


--
-- Name: context_materialization_bindings context_materialization_bindings_workspace_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.context_materialization_bindings
    ADD CONSTRAINT context_materialization_bindings_workspace_id_fkey FOREIGN KEY (workspace_id) REFERENCES public.workspaces(id) ON DELETE CASCADE;


--
-- Name: context_materialization_observations context_materialization_observations_binding_context_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.context_materialization_observations
    ADD CONSTRAINT context_materialization_observations_binding_context_fkey FOREIGN KEY (materialization_binding_id, authoring_context_id) REFERENCES public.context_materialization_bindings(id, authoring_context_id) ON DELETE CASCADE;


--
-- Name: core_control_idempotency_keys core_control_idempotency_keys_run_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.core_control_idempotency_keys
    ADD CONSTRAINT core_control_idempotency_keys_run_id_fkey FOREIGN KEY (run_id) REFERENCES public.runs(id) ON DELETE CASCADE;


--
-- Name: credentials credentials_created_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.credentials
    ADD CONSTRAINT credentials_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.users(id) ON DELETE SET NULL;


--
-- Name: credentials credentials_lab_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.credentials
    ADD CONSTRAINT credentials_lab_id_fkey FOREIGN KEY (lab_id) REFERENCES public.labs(id) ON DELETE CASCADE;


--
-- Name: authoring_context_discovery_refresh_claims discovery_refresh_claims_binding_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.authoring_context_discovery_refresh_claims
    ADD CONSTRAINT discovery_refresh_claims_binding_fkey FOREIGN KEY (materialization_binding_id) REFERENCES public.context_materialization_bindings(id) ON DELETE CASCADE;


--
-- Name: authoring_context_discovery_refresh_claims discovery_refresh_claims_context_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.authoring_context_discovery_refresh_claims
    ADD CONSTRAINT discovery_refresh_claims_context_fkey FOREIGN KEY (authoring_context_id) REFERENCES public.authoring_contexts(id) ON DELETE CASCADE;


--
-- Name: authoring_context_discovery_refresh_claims discovery_refresh_claims_endpoint_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.authoring_context_discovery_refresh_claims
    ADD CONSTRAINT discovery_refresh_claims_endpoint_fkey FOREIGN KEY (compute_endpoint_id) REFERENCES public.compute_endpoints(id) ON DELETE CASCADE;


--
-- Name: events events_execution_attempt_run_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.events
    ADD CONSTRAINT events_execution_attempt_run_fkey FOREIGN KEY (execution_attempt_id, run_id) REFERENCES public.execution_attempts(id, run_id);


--
-- Name: events events_run_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.events
    ADD CONSTRAINT events_run_id_fkey FOREIGN KEY (run_id) REFERENCES public.runs(id) ON DELETE CASCADE;


--
-- Name: execution_attempts execution_attempts_compute_endpoint_backend_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.execution_attempts
    ADD CONSTRAINT execution_attempts_compute_endpoint_backend_id_fkey FOREIGN KEY (compute_endpoint_backend_id) REFERENCES public.compute_endpoint_backends(id) ON DELETE SET NULL;


--
-- Name: execution_attempts execution_attempts_compute_endpoint_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.execution_attempts
    ADD CONSTRAINT execution_attempts_compute_endpoint_id_fkey FOREIGN KEY (compute_endpoint_id) REFERENCES public.compute_endpoints(id) ON DELETE SET NULL;


--
-- Name: execution_attempts execution_attempts_compute_pool_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.execution_attempts
    ADD CONSTRAINT execution_attempts_compute_pool_id_fkey FOREIGN KEY (compute_pool_id) REFERENCES public.compute_pools(id) ON DELETE SET NULL;


--
-- Name: execution_attempts execution_attempts_execution_plan_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.execution_attempts
    ADD CONSTRAINT execution_attempts_execution_plan_id_fkey FOREIGN KEY (execution_plan_id) REFERENCES public.compiled_execution_plans(id) ON DELETE CASCADE;


--
-- Name: execution_attempts execution_attempts_parent_attempt_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.execution_attempts
    ADD CONSTRAINT execution_attempts_parent_attempt_id_fkey FOREIGN KEY (parent_attempt_id) REFERENCES public.execution_attempts(id) ON DELETE SET NULL;


--
-- Name: execution_attempts execution_attempts_run_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.execution_attempts
    ADD CONSTRAINT execution_attempts_run_id_fkey FOREIGN KEY (run_id) REFERENCES public.runs(id) ON DELETE CASCADE;


--
-- Name: execution_attempts execution_attempts_runtime_call_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.execution_attempts
    ADD CONSTRAINT execution_attempts_runtime_call_id_fkey FOREIGN KEY (runtime_call_id) REFERENCES public.runtime_calls(id) ON DELETE SET NULL;


-- Name: execution_attempts execution_attempts_workspace_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.execution_attempts
    ADD CONSTRAINT execution_attempts_workspace_id_fkey FOREIGN KEY (workspace_id) REFERENCES public.workspaces(id) ON DELETE SET NULL;


--
-- Name: execution_output_preparations execution_output_preparations_execution_attempt_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.execution_output_preparations
    ADD CONSTRAINT execution_output_preparations_execution_attempt_id_fkey FOREIGN KEY (execution_attempt_id) REFERENCES public.execution_attempts(id) ON DELETE CASCADE;


--
-- Name: execution_outputs execution_outputs_execution_attempt_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

-- Producer identity is provenance; referenced values can outlive their producing run.


--
-- Name: execution_outputs execution_outputs_lab_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.execution_outputs
    ADD CONSTRAINT execution_outputs_lab_id_fkey FOREIGN KEY (lab_id) REFERENCES public.labs(id) ON DELETE CASCADE;


--
-- Name: execution_outputs execution_outputs_linked_artifact_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--




--
-- Name: execution_outputs execution_outputs_run_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

-- Producer identity is provenance; referenced values can outlive their producing run.


--
-- Name: execution_outputs execution_outputs_source_execution_output_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

-- Producer identity is provenance; referenced values can outlive their producing run.


--
-- Name: experiments experiments_created_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.experiments
    ADD CONSTRAINT experiments_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.users(id) ON DELETE SET NULL;


--
-- Name: experiments experiments_lab_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.experiments
    ADD CONSTRAINT experiments_lab_id_fkey FOREIGN KEY (lab_id) REFERENCES public.labs(id) ON DELETE CASCADE;


--
-- Name: experiments experiments_parent_experiment_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.experiments
    ADD CONSTRAINT experiments_parent_experiment_id_fkey FOREIGN KEY (parent_experiment_id) REFERENCES public.experiments(id) ON DELETE SET NULL;


--
-- Name: session_attachment_initialization_intents fk_session_attachment_initialization_intents_claim; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachment_initialization_intents
    ADD CONSTRAINT fk_session_attachment_initialization_intents_claim FOREIGN KEY (id) REFERENCES public.session_attachment_mutation_claims(id) ON DELETE CASCADE;


--
-- Name: gate_firing_actions gate_firing_actions_gate_firing_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.gate_firing_actions
    ADD CONSTRAINT gate_firing_actions_gate_firing_id_fkey FOREIGN KEY (gate_firing_id) REFERENCES public.gate_firings(id) ON DELETE CASCADE;


--
-- Name: gate_firings gate_firings_gate_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.gate_firings
    ADD CONSTRAINT gate_firings_gate_id_fkey FOREIGN KEY (gate_id) REFERENCES public.gates(id) ON DELETE CASCADE;


--
-- Name: gate_firings gate_firings_trigger_event_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.gate_firings
    ADD CONSTRAINT gate_firings_trigger_event_fkey FOREIGN KEY (trigger_event_id, trigger_run_sequence) REFERENCES public.events(id, run_sequence) ON DELETE CASCADE;


--
-- Name: gate_wake_targets gate_wake_targets_gate_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.gate_wake_targets
    ADD CONSTRAINT gate_wake_targets_gate_id_fkey FOREIGN KEY (gate_id) REFERENCES public.gates(id) ON DELETE CASCADE;


--
-- Name: gate_wake_targets gate_wake_targets_model_route_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.gate_wake_targets
    ADD CONSTRAINT gate_wake_targets_model_route_id_fkey FOREIGN KEY (model_route_id) REFERENCES public.model_routes(id) ON DELETE RESTRICT;


--
-- Name: gate_wake_targets gate_wake_targets_transcript_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.gate_wake_targets
    ADD CONSTRAINT gate_wake_targets_transcript_id_fkey FOREIGN KEY (transcript_id) REFERENCES public.session_transcripts(id) ON DELETE SET NULL;


--
-- Name: gates gates_created_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.gates
    ADD CONSTRAINT gates_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.users(id) ON DELETE SET NULL;


--
-- Name: gates gates_run_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.gates
    ADD CONSTRAINT gates_run_id_fkey FOREIGN KEY (run_id) REFERENCES public.runs(id) ON DELETE CASCADE;


--
-- Name: identity_links identity_links_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.identity_links
    ADD CONSTRAINT identity_links_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: image_builds image_builds_created_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.image_builds
    ADD CONSTRAINT image_builds_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.users(id) ON DELETE SET NULL;


--
-- Name: image_builds image_builds_lab_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.image_builds
    ADD CONSTRAINT image_builds_lab_id_fkey FOREIGN KEY (lab_id) REFERENCES public.labs(id) ON DELETE CASCADE;


--
-- Name: image_builds image_builds_mutation_claim_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.image_builds
    ADD CONSTRAINT image_builds_mutation_claim_id_fkey FOREIGN KEY (mutation_claim_id) REFERENCES public.session_attachment_mutation_claims(id) ON DELETE SET NULL;


--
-- Name: image_versions image_versions_created_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.image_versions
    ADD CONSTRAINT image_versions_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.users(id) ON DELETE SET NULL;


--
-- Name: image_versions image_versions_lab_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.image_versions
    ADD CONSTRAINT image_versions_lab_id_fkey FOREIGN KEY (lab_id) REFERENCES public.labs(id) ON DELETE CASCADE;


--
-- Name: inference_catalog_settings inference_catalog_settings_default_route_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.inference_catalog_settings
    ADD CONSTRAINT inference_catalog_settings_default_route_fkey FOREIGN KEY (default_model_route_id) REFERENCES public.model_routes(id) ON DELETE RESTRICT;


--
-- Name: inference_connections inference_connections_created_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.inference_connections
    ADD CONSTRAINT inference_connections_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.users(id) ON DELETE SET NULL;


--
-- Name: inference_connections inference_connections_team_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.inference_connections
    ADD CONSTRAINT inference_connections_lab_id_fkey FOREIGN KEY (lab_id) REFERENCES public.labs(id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.models
    ADD CONSTRAINT models_lab_id_fkey FOREIGN KEY (lab_id) REFERENCES public.labs(id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.inference_connections
    ADD CONSTRAINT inference_connections_team_id_fkey FOREIGN KEY (team_id) REFERENCES public.teams(id) ON DELETE RESTRICT;


--
-- Name: interactive_connection_leases interactive_connection_leases_team_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.interactive_connection_leases
    ADD CONSTRAINT interactive_connection_leases_team_id_fkey FOREIGN KEY (team_id) REFERENCES public.teams(id) ON DELETE CASCADE;


--
-- Name: interactive_connection_leases interactive_connection_leases_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.interactive_connection_leases
    ADD CONSTRAINT interactive_connection_leases_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: lab_members lab_members_lab_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.lab_members
    ADD CONSTRAINT lab_members_lab_id_fkey FOREIGN KEY (lab_id) REFERENCES public.labs(id) ON DELETE CASCADE;


--
-- Name: lab_members lab_members_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.lab_members
    ADD CONSTRAINT lab_members_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: lab_run_number_allocators lab_run_number_allocators_lab_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.lab_run_number_allocators
    ADD CONSTRAINT lab_run_number_allocators_lab_id_fkey FOREIGN KEY (lab_id) REFERENCES public.labs(id) ON DELETE CASCADE;


--
-- Name: labs labs_creator_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.labs
    ADD CONSTRAINT labs_creator_id_fkey FOREIGN KEY (creator_id) REFERENCES public.users(id);


--
-- Name: labs labs_team_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.labs
    ADD CONSTRAINT labs_team_id_fkey FOREIGN KEY (team_id) REFERENCES public.teams(id);


--
-- Name: live_discovery_payloads live_discovery_payloads_authoring_context_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.live_discovery_payloads
    ADD CONSTRAINT live_discovery_payloads_authoring_context_id_fkey FOREIGN KEY (authoring_context_id) REFERENCES public.authoring_contexts(id) ON DELETE CASCADE;


--
-- Name: live_discovery_payloads live_discovery_payloads_compute_endpoint_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.live_discovery_payloads
    ADD CONSTRAINT live_discovery_payloads_compute_endpoint_id_fkey FOREIGN KEY (compute_endpoint_id) REFERENCES public.compute_endpoints(id) ON DELETE CASCADE;


--
-- Name: live_discovery_payloads live_discovery_payloads_materialization_binding_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.live_discovery_payloads
    ADD CONSTRAINT live_discovery_payloads_materialization_binding_id_fkey FOREIGN KEY (materialization_binding_id) REFERENCES public.context_materialization_bindings(id) ON DELETE CASCADE;


--
-- Name: login_sessions login_sessions_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.login_sessions
    ADD CONSTRAINT login_sessions_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id);


--
-- Name: managed_artifact_blobs managed_artifact_blobs_lab_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.managed_artifact_blobs
    ADD CONSTRAINT managed_artifact_blobs_lab_id_fkey FOREIGN KEY (lab_id) REFERENCES public.labs(id) ON DELETE CASCADE;


--
-- Name: model_route_pricing model_route_pricing_route_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.model_route_pricing
    ADD CONSTRAINT model_route_pricing_route_id_fkey FOREIGN KEY (model_route_id) REFERENCES public.model_routes(id) ON DELETE RESTRICT;


--
-- Name: model_routes model_routes_connection_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.model_routes
    ADD CONSTRAINT model_routes_connection_id_fkey FOREIGN KEY (inference_connection_id) REFERENCES public.inference_connections(id) ON DELETE RESTRICT;


--
-- Name: model_routes model_routes_model_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.model_routes
    ADD CONSTRAINT model_routes_model_id_fkey FOREIGN KEY (model_id) REFERENCES public.models(id) ON DELETE RESTRICT;


--
-- Name: models models_origin_lab_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.models
    ADD CONSTRAINT models_origin_lab_id_fkey FOREIGN KEY (origin_lab_id) REFERENCES public.labs(id) ON DELETE SET NULL;


--
-- Name: models models_origin_run_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.models
    ADD CONSTRAINT models_origin_run_id_fkey FOREIGN KEY (origin_run_id) REFERENCES public.runs(id) ON DELETE SET NULL;


--
-- Name: models models_team_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.models
    ADD CONSTRAINT models_team_id_fkey FOREIGN KEY (team_id) REFERENCES public.teams(id) ON DELETE RESTRICT;


--
-- Name: overlay_inspectors overlay_inspectors_attachment_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.overlay_inspectors
    ADD CONSTRAINT overlay_inspectors_attachment_id_fkey FOREIGN KEY (attachment_id) REFERENCES public.session_attachments(id) ON DELETE CASCADE;


--
-- Name: overlay_inspectors overlay_inspectors_created_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.overlay_inspectors
    ADD CONSTRAINT overlay_inspectors_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.users(id);


--
-- Name: overlay_inspectors overlay_inspectors_workspace_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.overlay_inspectors
    ADD CONSTRAINT overlay_inspectors_workspace_id_fkey FOREIGN KEY (workspace_id) REFERENCES public.workspaces(id) ON DELETE CASCADE;


--
-- Name: provider_connection_secret_versions provider_connection_secret_versions_created_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.provider_connection_secret_versions
    ADD CONSTRAINT provider_connection_secret_versions_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.users(id) ON DELETE SET NULL;


--
-- Name: provider_connection_secret_versions provider_connection_secret_versions_provider_connection_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.provider_connection_secret_versions
    ADD CONSTRAINT provider_connection_secret_versions_provider_connection_id_fkey FOREIGN KEY (provider_connection_id) REFERENCES public.provider_connections(id) ON DELETE CASCADE;


--
-- Name: provider_connections provider_connections_active_secret_version_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.provider_connections
    ADD CONSTRAINT provider_connections_active_secret_version_id_fkey FOREIGN KEY (active_secret_version_id) REFERENCES public.provider_connection_secret_versions(id) ON DELETE SET NULL;


--
-- Name: provider_connections provider_connections_created_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.provider_connections
    ADD CONSTRAINT provider_connections_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.users(id) ON DELETE SET NULL;


--
-- Name: provider_connections provider_connections_lab_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.provider_connections
    ADD CONSTRAINT provider_connections_lab_id_fkey FOREIGN KEY (lab_id) REFERENCES public.labs(id) ON DELETE CASCADE;


--
-- Name: published_branch_heads published_branch_heads_lab_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.published_branch_heads
    ADD CONSTRAINT published_branch_heads_lab_id_fkey FOREIGN KEY (lab_id) REFERENCES public.labs(id) ON DELETE CASCADE;


--
-- Name: published_snapshots published_snapshots_lab_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.published_snapshots
    ADD CONSTRAINT published_snapshots_lab_id_fkey FOREIGN KEY (lab_id) REFERENCES public.labs(id) ON DELETE CASCADE;


--
-- Name: refresh_tokens refresh_tokens_replaced_by_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.refresh_tokens
    ADD CONSTRAINT refresh_tokens_replaced_by_id_fkey FOREIGN KEY (replaced_by_id) REFERENCES public.refresh_tokens(id);


--
-- Name: refresh_tokens refresh_tokens_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.refresh_tokens
    ADD CONSTRAINT refresh_tokens_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: run_event_heads run_event_heads_run_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.run_event_heads
    ADD CONSTRAINT run_event_heads_run_id_fkey FOREIGN KEY (run_id) REFERENCES public.runs(id) ON DELETE CASCADE;


--
-- Name: run_input_lineage run_input_lineage_run_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.run_input_lineage
    ADD CONSTRAINT run_input_lineage_run_id_fkey FOREIGN KEY (run_id) REFERENCES public.runs(id) ON DELETE CASCADE;


--
-- Name: run_policy_state run_policy_state_run_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.run_policy_state
    ADD CONSTRAINT run_policy_state_run_id_fkey FOREIGN KEY (run_id) REFERENCES public.runs(id) ON DELETE CASCADE;


--
-- Name: run_preparations run_preparations_run_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.run_preparations
    ADD CONSTRAINT run_preparations_run_id_fkey FOREIGN KEY (run_id) REFERENCES public.runs(id) ON DELETE CASCADE;


--
-- Name: run_profiles run_profiles_lab_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.run_profiles
    ADD CONSTRAINT run_profiles_lab_id_fkey FOREIGN KEY (lab_id) REFERENCES public.labs(id) ON DELETE CASCADE;


--
-- Name: run_wake_transcript_seeds run_wake_transcript_seeds_principal_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.run_wake_transcript_seeds
    ADD CONSTRAINT run_wake_transcript_seeds_principal_user_id_fkey FOREIGN KEY (principal_user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: run_wake_transcript_seeds run_wake_transcript_seeds_run_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.run_wake_transcript_seeds
    ADD CONSTRAINT run_wake_transcript_seeds_run_id_fkey FOREIGN KEY (run_id) REFERENCES public.runs(id) ON DELETE CASCADE;


--
-- Name: runs runs_experiment_lab_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.runs
    ADD CONSTRAINT runs_experiment_lab_id_fkey FOREIGN KEY (experiment_id, lab_id) REFERENCES public.experiments(id, lab_id);


--
-- Name: runs runs_lab_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.runs
    ADD CONSTRAINT runs_lab_id_fkey FOREIGN KEY (lab_id) REFERENCES public.labs(id) ON DELETE RESTRICT;


--
-- Name: runs runs_launch_session_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.runs
    ADD CONSTRAINT runs_launch_session_id_fkey FOREIGN KEY (launch_session_id) REFERENCES public.athena_sessions(id) ON DELETE SET NULL;


--
-- Name: runs runs_launch_transcript_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.runs
    ADD CONSTRAINT runs_launch_transcript_id_fkey FOREIGN KEY (launch_transcript_id) REFERENCES public.session_transcripts(id) ON DELETE SET NULL;


--
-- Name: runs runs_parent_run_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.runs
    ADD CONSTRAINT runs_parent_run_id_fkey FOREIGN KEY (parent_run_id) REFERENCES public.runs(id) ON DELETE RESTRICT;


--
-- Name: runs runs_principal_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.runs
    ADD CONSTRAINT runs_principal_user_id_fkey FOREIGN KEY (principal_user_id) REFERENCES public.users(id) ON DELETE SET NULL;


--
-- Name: runtime_call_input_uploads runtime_call_input_uploads_parent_attempt_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.runtime_call_input_uploads
    ADD CONSTRAINT runtime_call_input_uploads_parent_attempt_id_fkey FOREIGN KEY (parent_execution_attempt_id) REFERENCES public.execution_attempts(id) ON DELETE CASCADE;


--
-- Name: runtime_call_input_uploads runtime_call_input_uploads_upload_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.runtime_call_input_uploads
    ADD CONSTRAINT runtime_call_input_uploads_upload_id_fkey FOREIGN KEY (upload_id) REFERENCES public.artifact_uploads(id) ON DELETE CASCADE;


--
-- Name: runtime_call_inputs runtime_call_inputs_runtime_call_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.runtime_call_inputs
    ADD CONSTRAINT runtime_call_inputs_runtime_call_id_fkey FOREIGN KEY (runtime_call_id) REFERENCES public.runtime_calls(id) ON DELETE CASCADE;


--
-- Name: runtime_call_inputs runtime_call_inputs_upload_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--




--
-- Name: runtime_call_outputs runtime_call_outputs_execution_output_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.runtime_call_outputs
    ADD CONSTRAINT runtime_call_outputs_execution_output_id_fkey FOREIGN KEY (execution_output_id) REFERENCES public.execution_outputs(id) ON DELETE CASCADE;


--
-- Name: runtime_call_outputs runtime_call_outputs_runtime_call_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.runtime_call_outputs
    ADD CONSTRAINT runtime_call_outputs_runtime_call_id_fkey FOREIGN KEY (runtime_call_id) REFERENCES public.runtime_calls(id) ON DELETE CASCADE;


--
-- Name: runtime_calls runtime_calls_parent_execution_attempt_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.runtime_calls
    ADD CONSTRAINT runtime_calls_parent_execution_attempt_id_fkey FOREIGN KEY (parent_execution_attempt_id, run_id) REFERENCES public.execution_attempts(id, run_id) ON DELETE CASCADE;


--
-- Name: session_attachment_initialization_intents session_attachment_init_intents_authoring_context_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachment_initialization_intents
    ADD CONSTRAINT session_attachment_init_intents_authoring_context_fkey FOREIGN KEY (authoring_context_id) REFERENCES public.authoring_contexts(id) ON DELETE CASCADE;


--
-- Name: session_attachment_initialization_intents session_attachment_init_intents_authoring_pool_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachment_initialization_intents
    ADD CONSTRAINT session_attachment_init_intents_authoring_pool_fkey FOREIGN KEY (authoring_compute_pool_id) REFERENCES public.compute_pools(id);


--
-- Name: session_attachment_initialization_intents session_attachment_init_intents_target_endpoint_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachment_initialization_intents
    ADD CONSTRAINT session_attachment_init_intents_target_endpoint_fkey FOREIGN KEY (target_compute_endpoint_id) REFERENCES public.compute_endpoints(id) ON DELETE CASCADE;


--
-- Name: session_attachment_initialization_intents session_attachment_initialization_intents_attachment_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachment_initialization_intents
    ADD CONSTRAINT session_attachment_initialization_intents_attachment_id_fkey FOREIGN KEY (attachment_id) REFERENCES public.session_attachments(id) ON DELETE CASCADE;


--
-- Name: session_attachment_initialization_intents session_attachment_initialization_intents_session_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachment_initialization_intents
    ADD CONSTRAINT session_attachment_initialization_intents_session_id_fkey FOREIGN KEY (session_id) REFERENCES public.athena_sessions(id) ON DELETE CASCADE;


--
-- Name: session_attachment_initialization_intents session_attachment_initialization_intents_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachment_initialization_intents
    ADD CONSTRAINT session_attachment_initialization_intents_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: session_attachment_initialization_intents session_attachment_initialization_intents_workspace_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachment_initialization_intents
    ADD CONSTRAINT session_attachment_initialization_intents_workspace_id_fkey FOREIGN KEY (workspace_id) REFERENCES public.workspaces(id) ON DELETE CASCADE;


--
-- Name: session_attachment_mutation_claims session_attachment_mutation_claims_attachment_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachment_mutation_claims
    ADD CONSTRAINT session_attachment_mutation_claims_attachment_id_fkey FOREIGN KEY (attachment_id) REFERENCES public.session_attachments(id) ON DELETE CASCADE;


--
-- Name: session_attachment_mutation_claims session_attachment_mutation_claims_authoring_context_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachment_mutation_claims
    ADD CONSTRAINT session_attachment_mutation_claims_authoring_context_id_fkey FOREIGN KEY (authoring_context_id) REFERENCES public.authoring_contexts(id) ON DELETE CASCADE;


--
-- Name: session_attachment_mutation_claims session_attachment_mutation_claims_session_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachment_mutation_claims
    ADD CONSTRAINT session_attachment_mutation_claims_session_id_fkey FOREIGN KEY (session_id) REFERENCES public.athena_sessions(id) ON DELETE CASCADE;


--
-- Name: session_attachment_mutation_claims session_attachment_mutation_claims_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachment_mutation_claims
    ADD CONSTRAINT session_attachment_mutation_claims_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: session_attachment_placement_intents session_attachment_placement_intents_attachment_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachment_placement_intents
    ADD CONSTRAINT session_attachment_placement_intents_attachment_id_fkey FOREIGN KEY (attachment_id) REFERENCES public.session_attachments(id) ON DELETE CASCADE;


--
-- Name: session_attachment_placement_intents session_attachment_placement_intents_authoring_compute_pool_id_; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachment_placement_intents
    ADD CONSTRAINT session_attachment_placement_intents_authoring_compute_pool_id_ FOREIGN KEY (authoring_compute_pool_id) REFERENCES public.compute_pools(id);


--
-- Name: session_attachment_placement_intents session_attachment_placement_intents_authoring_context_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachment_placement_intents
    ADD CONSTRAINT session_attachment_placement_intents_authoring_context_id_fkey FOREIGN KEY (authoring_context_id) REFERENCES public.authoring_contexts(id) ON DELETE CASCADE;


--
-- Name: session_attachment_placement_intents session_attachment_placement_intents_target_binding_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachment_placement_intents
    ADD CONSTRAINT session_attachment_placement_intents_target_binding_id_fkey FOREIGN KEY (target_materialization_binding_id) REFERENCES public.context_materialization_bindings(id) ON DELETE SET NULL;


--
-- Name: session_attachment_placement_intents session_attachment_placement_intents_target_compute_endpoint_id; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachment_placement_intents
    ADD CONSTRAINT session_attachment_placement_intents_target_compute_endpoint_id FOREIGN KEY (target_compute_endpoint_id) REFERENCES public.compute_endpoints(id) ON DELETE CASCADE;


--
-- Name: session_attachment_placement_intents session_attachment_placement_intents_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachment_placement_intents
    ADD CONSTRAINT session_attachment_placement_intents_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: session_attachment_placement_intents session_attachment_placement_intents_workspace_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachment_placement_intents
    ADD CONSTRAINT session_attachment_placement_intents_workspace_id_fkey FOREIGN KEY (workspace_id) REFERENCES public.workspaces(id) ON DELETE CASCADE;


--
-- Name: session_attachments session_attachments_preferred_compute_endpoint_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachments
    ADD CONSTRAINT session_attachments_preferred_compute_endpoint_id_fkey FOREIGN KEY (preferred_compute_endpoint_id) REFERENCES public.compute_endpoints(id) ON DELETE SET NULL;


--
-- Name: session_attachments session_attachments_selected_authoring_context_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachments
    ADD CONSTRAINT session_attachments_selected_authoring_context_id_fkey FOREIGN KEY (selected_authoring_context_id) REFERENCES public.authoring_contexts(id) ON DELETE RESTRICT;


--
-- Name: session_attachments session_attachments_session_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachments
    ADD CONSTRAINT session_attachments_session_id_fkey FOREIGN KEY (session_id) REFERENCES public.athena_sessions(id) ON DELETE CASCADE;


--
-- Name: session_attachments session_attachments_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachments
    ADD CONSTRAINT session_attachments_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: session_attachments session_attachments_workspace_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_attachments
    ADD CONSTRAINT session_attachments_workspace_id_fkey FOREIGN KEY (workspace_id) REFERENCES public.workspaces(id) ON DELETE CASCADE;


--
-- Name: session_directives session_directives_source_gate_firing_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_directives
    ADD CONSTRAINT session_directives_source_gate_firing_id_fkey FOREIGN KEY (source_gate_firing_id) REFERENCES public.gate_firings(id) ON DELETE SET NULL;


--
-- Name: session_directives session_directives_source_run_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_directives
    ADD CONSTRAINT session_directives_source_run_id_fkey FOREIGN KEY (source_run_id) REFERENCES public.runs(id) ON DELETE SET NULL;


--
-- Name: session_directives session_directives_transcript_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_directives
    ADD CONSTRAINT session_directives_transcript_id_fkey FOREIGN KEY (transcript_id) REFERENCES public.session_transcripts(id) ON DELETE CASCADE;


--
-- Name: session_directives session_directives_turn_owner_directive_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_directives
    ADD CONSTRAINT session_directives_turn_owner_directive_id_fkey FOREIGN KEY (turn_owner_directive_id) REFERENCES public.session_directives(id);


--
-- Name: session_events session_events_directive_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_events
    ADD CONSTRAINT session_events_directive_id_fkey FOREIGN KEY (directive_id) REFERENCES public.session_directives(id) ON DELETE SET NULL;


--
-- Name: session_events session_events_pending_request_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_events
    ADD CONSTRAINT session_events_pending_request_id_fkey FOREIGN KEY (pending_request_id) REFERENCES public.session_pending_requests(id) ON DELETE SET NULL;


--
-- Name: session_events session_events_transcript_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_events
    ADD CONSTRAINT session_events_transcript_id_fkey FOREIGN KEY (transcript_id) REFERENCES public.session_transcripts(id) ON DELETE CASCADE;


--
-- Name: session_events session_events_turn_call_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_events
    ADD CONSTRAINT session_events_turn_call_id_fkey FOREIGN KEY (turn_call_id) REFERENCES public.session_turn_calls(id) ON DELETE SET NULL;


--
-- Name: session_events session_events_turn_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_events
    ADD CONSTRAINT session_events_turn_id_fkey FOREIGN KEY (turn_id) REFERENCES public.session_turns(id) ON DELETE SET NULL;


--
-- Name: session_pending_requests session_pending_requests_turn_call_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_pending_requests
    ADD CONSTRAINT session_pending_requests_turn_call_id_fkey FOREIGN KEY (turn_call_id) REFERENCES public.session_turn_calls(id) ON DELETE SET NULL;


--
-- Name: session_pending_requests session_pending_requests_turn_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_pending_requests
    ADD CONSTRAINT session_pending_requests_turn_id_fkey FOREIGN KEY (turn_id) REFERENCES public.session_turns(id) ON DELETE CASCADE;


--
-- Name: session_process_sessions session_process_sessions_attachment_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_process_sessions
    ADD CONSTRAINT session_process_sessions_attachment_id_fkey FOREIGN KEY (attachment_id) REFERENCES public.session_attachments(id) ON DELETE CASCADE;


--
-- Name: session_process_sessions session_process_sessions_compute_endpoint_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_process_sessions
    ADD CONSTRAINT session_process_sessions_compute_endpoint_id_fkey FOREIGN KEY (compute_endpoint_id) REFERENCES public.compute_endpoints(id) ON DELETE RESTRICT;


--
-- Name: session_process_sessions session_process_sessions_session_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_process_sessions
    ADD CONSTRAINT session_process_sessions_session_id_fkey FOREIGN KEY (session_id) REFERENCES public.athena_sessions(id) ON DELETE CASCADE;


--
-- Name: session_process_sessions session_process_sessions_start_turn_call_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_process_sessions
    ADD CONSTRAINT session_process_sessions_start_turn_call_id_fkey FOREIGN KEY (start_turn_call_id) REFERENCES public.session_turn_calls(id) ON DELETE CASCADE;


--
-- Name: session_process_sessions session_process_sessions_transcript_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_process_sessions
    ADD CONSTRAINT session_process_sessions_transcript_id_fkey FOREIGN KEY (transcript_id) REFERENCES public.session_transcripts(id) ON DELETE CASCADE;


--
-- Name: session_stream_events session_stream_events_transcript_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_stream_events
    ADD CONSTRAINT session_stream_events_transcript_id_fkey FOREIGN KEY (transcript_id) REFERENCES public.session_stream_heads(transcript_id) ON DELETE CASCADE;


--
-- Name: session_stream_heads session_stream_heads_transcript_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_stream_heads
    ADD CONSTRAINT session_stream_heads_transcript_id_fkey FOREIGN KEY (transcript_id) REFERENCES public.session_transcripts(id) ON DELETE CASCADE;


--
-- Name: session_transcript_items session_transcript_items_pending_request_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_transcript_items
    ADD CONSTRAINT session_transcript_items_pending_request_id_fkey FOREIGN KEY (pending_request_id) REFERENCES public.session_pending_requests(id) ON DELETE SET NULL;


--
-- Name: session_transcript_items session_transcript_items_session_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_transcript_items
    ADD CONSTRAINT session_transcript_items_session_id_fkey FOREIGN KEY (session_id) REFERENCES public.athena_sessions(id) ON DELETE CASCADE;


--
-- Name: session_transcript_items session_transcript_items_source_event_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_transcript_items
    ADD CONSTRAINT session_transcript_items_source_event_id_fkey FOREIGN KEY (source_event_id) REFERENCES public.session_events(id) ON DELETE SET NULL;


--
-- Name: session_transcript_items session_transcript_items_transcript_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_transcript_items
    ADD CONSTRAINT session_transcript_items_transcript_id_fkey FOREIGN KEY (transcript_id) REFERENCES public.session_transcripts(id) ON DELETE CASCADE;


--
-- Name: session_transcript_items session_transcript_items_turn_call_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_transcript_items
    ADD CONSTRAINT session_transcript_items_turn_call_id_fkey FOREIGN KEY (turn_call_id) REFERENCES public.session_turn_calls(id) ON DELETE CASCADE;


--
-- Name: session_transcript_items session_transcript_items_turn_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_transcript_items
    ADD CONSTRAINT session_transcript_items_turn_id_fkey FOREIGN KEY (turn_id) REFERENCES public.session_turns(id) ON DELETE SET NULL;


--
-- Name: session_transcript_runtime_claims session_transcript_runtime_claims_team_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_transcript_runtime_claims
    ADD CONSTRAINT session_transcript_runtime_claims_team_id_fkey FOREIGN KEY (team_id) REFERENCES public.teams(id) ON DELETE CASCADE;


--
-- Name: session_transcript_runtime_claims session_transcript_runtime_claims_transcript_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_transcript_runtime_claims
    ADD CONSTRAINT session_transcript_runtime_claims_transcript_id_fkey FOREIGN KEY (transcript_id) REFERENCES public.session_transcripts(id) ON DELETE CASCADE;


--
-- Name: session_transcripts session_transcripts_model_route_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_transcripts
    ADD CONSTRAINT session_transcripts_model_route_id_fkey FOREIGN KEY (model_route_id) REFERENCES public.model_routes(id) ON DELETE RESTRICT;


--
-- Name: session_transcripts session_transcripts_session_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_transcripts
    ADD CONSTRAINT session_transcripts_session_id_fkey FOREIGN KEY (session_id) REFERENCES public.athena_sessions(id) ON DELETE CASCADE;


--
-- Name: session_transcripts session_transcripts_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_transcripts
    ADD CONSTRAINT session_transcripts_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: session_turn_calls session_turn_calls_turn_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_turn_calls
    ADD CONSTRAINT session_turn_calls_turn_id_fkey FOREIGN KEY (turn_id) REFERENCES public.session_turns(id) ON DELETE CASCADE;


--
-- Name: session_turns session_turns_route_identity_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_turns
    ADD CONSTRAINT session_turns_route_identity_fkey FOREIGN KEY (model_route_id, model_id, inference_connection_id) REFERENCES public.model_routes(id, model_id, inference_connection_id) ON DELETE RESTRICT;


--
-- Name: session_turns session_turns_session_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_turns
    ADD CONSTRAINT session_turns_session_id_fkey FOREIGN KEY (session_id) REFERENCES public.athena_sessions(id) ON DELETE CASCADE;


--
-- Name: session_turns session_turns_source_directive_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_turns
    ADD CONSTRAINT session_turns_source_directive_id_fkey FOREIGN KEY (source_directive_id) REFERENCES public.session_directives(id) ON DELETE SET NULL;


--
-- Name: session_turns session_turns_transcript_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_turns
    ADD CONSTRAINT session_turns_transcript_id_fkey FOREIGN KEY (transcript_id) REFERENCES public.session_transcripts(id) ON DELETE CASCADE;


--
-- Name: session_turns session_turns_usage_ledger_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_turns
    ADD CONSTRAINT session_turns_usage_ledger_id_fkey FOREIGN KEY (usage_ledger_id) REFERENCES public.usage_ledger(id) ON DELETE SET NULL;


--
-- Name: session_user_states session_user_states_authoring_compute_pool_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_user_states
    ADD CONSTRAINT session_user_states_authoring_compute_pool_id_fkey FOREIGN KEY (authoring_compute_pool_id) REFERENCES public.compute_pools(id);


--
-- Name: session_user_states session_user_states_session_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_user_states
    ADD CONSTRAINT session_user_states_session_id_fkey FOREIGN KEY (session_id) REFERENCES public.athena_sessions(id) ON DELETE CASCADE;


--
-- Name: session_user_states session_user_states_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.session_user_states
    ADD CONSTRAINT session_user_states_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: team_invites team_invites_invited_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.team_invites
    ADD CONSTRAINT team_invites_invited_by_fkey FOREIGN KEY (invited_by) REFERENCES public.users(id);


--
-- Name: team_invites team_invites_team_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.team_invites
    ADD CONSTRAINT team_invites_team_id_fkey FOREIGN KEY (team_id) REFERENCES public.teams(id) ON DELETE CASCADE;


--
-- Name: team_members team_members_team_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.team_members
    ADD CONSTRAINT team_members_team_id_fkey FOREIGN KEY (team_id) REFERENCES public.teams(id) ON DELETE CASCADE;


--
-- Name: team_members team_members_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.team_members
    ADD CONSTRAINT team_members_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: team_storage_usage team_storage_usage_team_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.team_storage_usage
    ADD CONSTRAINT team_storage_usage_team_id_fkey FOREIGN KEY (team_id) REFERENCES public.teams(id) ON DELETE CASCADE;


--
-- Name: usage_ledger usage_ledger_lab_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.usage_ledger
    ADD CONSTRAINT usage_ledger_lab_id_fkey FOREIGN KEY (lab_id) REFERENCES public.labs(id) ON DELETE SET NULL;


--
-- Name: usage_ledger usage_ledger_route_identity_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.usage_ledger
    ADD CONSTRAINT usage_ledger_route_identity_fkey FOREIGN KEY (model_route_id, model_id, inference_connection_id) REFERENCES public.model_routes(id, model_id, inference_connection_id) ON DELETE RESTRICT;


--
-- Name: usage_ledger usage_ledger_team_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.usage_ledger
    ADD CONSTRAINT usage_ledger_team_id_fkey FOREIGN KEY (team_id) REFERENCES public.teams(id) ON DELETE SET NULL;


--
-- Name: usage_ledger usage_ledger_turn_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.usage_ledger
    ADD CONSTRAINT usage_ledger_turn_id_fkey FOREIGN KEY (turn_id) REFERENCES public.session_turns(id) ON DELETE SET NULL;


--
-- Name: usage_ledger usage_ledger_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.usage_ledger
    ADD CONSTRAINT usage_ledger_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id);


--
-- Name: usage_ledger usage_ledger_workspace_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.usage_ledger
    ADD CONSTRAINT usage_ledger_workspace_id_fkey FOREIGN KEY (workspace_id) REFERENCES public.workspaces(id) ON DELETE SET NULL;


--
-- Name: users users_personal_team_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.users
    ADD CONSTRAINT users_personal_team_id_fkey FOREIGN KEY (personal_team_id) REFERENCES public.teams(id) ON DELETE RESTRICT;


--
-- Name: users users_selected_team_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.users
    ADD CONSTRAINT users_selected_team_id_fkey FOREIGN KEY (selected_team_id) REFERENCES public.teams(id) ON DELETE RESTRICT;


--
-- Name: workspaces workspaces_lab_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.workspaces
    ADD CONSTRAINT workspaces_lab_id_fkey FOREIGN KEY (lab_id) REFERENCES public.labs(id) ON DELETE CASCADE;


--
-- PostgreSQL database dump complete
--

-- Required singleton rows. The deployment manifest is reconciled into the
-- inference catalog after schema preflight on every server startup.
INSERT INTO public.inference_catalog_settings (singleton) VALUES (true);
INSERT INTO public.run_event_delivery_state (singleton, assigned_sequence) VALUES (1, 0);

-- pg_dump clears the session search path above. SQLx writes its migration
-- ledger after this file returns, so restore PostgreSQL's normal lookup path.
SET search_path TO "$user", public;

-- Pool-scoped scheduling state and transient admission receipts. These rows
-- coordinate provider egress; transcript drivers remain the execution owner.
CREATE TABLE public.inference_quota_pools (
    key text PRIMARY KEY CHECK (key <> '' AND key = btrim(key)),
    requests_per_minute bigint CHECK (requests_per_minute > 0),
    tokens_per_minute bigint CHECK (tokens_per_minute > 0),
    is_active boolean NOT NULL DEFAULT true,
    scheduler jsonb NOT NULL DEFAULT '{"requests":[],"virtual_time":0,"selected":null}',
    CHECK ((requests_per_minute IS NULL) = (tokens_per_minute IS NULL))
);

ALTER TABLE public.model_routes ADD COLUMN quota_pool_key text REFERENCES public.inference_quota_pools(key);

CREATE TABLE public.inference_admission_requests (
    id uuid PRIMARY KEY,
    pool_key text NOT NULL REFERENCES public.inference_quota_pools(key),
    -- Ownership identities deliberately have no cascading foreign keys:
    -- ending/deleting a transcript must not refund possibly dispatched work.
    transcript_id uuid NOT NULL,
    directive_id uuid NOT NULL,
    claim_token uuid NOT NULL,
    route_id uuid NOT NULL,
    user_id uuid NOT NULL,
    estimated_tokens bigint NOT NULL CHECK (estimated_tokens > 0),
    queued_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    admitted_at timestamptz,
    observed_tokens bigint CHECK (observed_tokens >= 0)
);
CREATE INDEX ix_inference_admission_waiting
    ON public.inference_admission_requests(pool_key, queued_at, id) WHERE admitted_at IS NULL;
CREATE INDEX ix_inference_admission_reservations
    ON public.inference_admission_requests(pool_key, admitted_at) WHERE admitted_at IS NOT NULL;

-- Notifications are hints. Admission always re-reads the authoritative pool
-- under its row lock; the existing supervised listener transports these wakes.
CREATE FUNCTION public.notify_inference_admission_change() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('athena_inference_admission', COALESCE(NEW.pool_key, OLD.pool_key));
    RETURN NULL;
END;
$$;
CREATE TRIGGER inference_admission_change
    AFTER INSERT OR DELETE OR UPDATE OF admitted_at ON public.inference_admission_requests
    FOR EACH ROW EXECUTE FUNCTION public.notify_inference_admission_change();

-- Lifecycle changes wake every affected pool, including followers of a dead
-- selected owner. Only pending requests need this lookup.
CREATE INDEX ix_inference_admission_waiting_transcript
    ON public.inference_admission_requests(transcript_id) WHERE admitted_at IS NULL;

CREATE FUNCTION public.notify_inference_transcript_waiters(target_transcript_id uuid) RETURNS void
    LANGUAGE sql AS $$
    SELECT pg_notify('athena_inference_admission', request.pool_key)
    FROM public.inference_admission_requests request
    WHERE request.transcript_id = target_transcript_id AND request.admitted_at IS NULL
    GROUP BY request.pool_key;
$$;

CREATE FUNCTION public.notify_inference_transcript_change() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    PERFORM public.notify_inference_transcript_waiters(COALESCE(NEW.id, OLD.id));
    RETURN NULL;
END;
$$;
CREATE TRIGGER inference_transcript_change
    AFTER DELETE OR UPDATE OF model_route_id, ended_at, lifecycle_generation
    ON public.session_transcripts
    FOR EACH ROW EXECUTE FUNCTION public.notify_inference_transcript_change();

CREATE FUNCTION public.notify_inference_waiter_owner_change() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    PERFORM public.notify_inference_transcript_waiters(COALESCE(NEW.transcript_id, OLD.transcript_id));
    IF TG_OP = 'UPDATE' AND OLD.transcript_id IS DISTINCT FROM NEW.transcript_id THEN
        PERFORM public.notify_inference_transcript_waiters(OLD.transcript_id);
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER inference_claim_change
    AFTER DELETE OR UPDATE OF claim_token, lifecycle_generation, lease_expires_at
    ON public.session_transcript_runtime_claims
    FOR EACH ROW EXECUTE FUNCTION public.notify_inference_waiter_owner_change();
CREATE TRIGGER inference_directive_change
    AFTER INSERT OR DELETE OR UPDATE OF status, kind, transcript_id
    ON public.session_directives
    FOR EACH ROW EXECUTE FUNCTION public.notify_inference_waiter_owner_change();

CREATE FUNCTION public.notify_inference_session_change() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    PERFORM public.notify_inference_transcript_waiters(transcript.id)
      FROM public.session_transcripts transcript WHERE transcript.session_id = NEW.id;
    RETURN NULL;
END;
$$;
CREATE TRIGGER inference_session_change
    AFTER UPDATE OF archived_at, archive_operation_id, lifecycle_generation
    ON public.athena_sessions
    FOR EACH ROW EXECUTE FUNCTION public.notify_inference_session_change();

CREATE FUNCTION public.notify_inference_pool_change() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('athena_inference_admission', NEW.key);
    RETURN NULL;
END;
$$;
CREATE TRIGGER inference_pool_change
    AFTER UPDATE OF requests_per_minute, tokens_per_minute, is_active
    ON public.inference_quota_pools
    FOR EACH ROW EXECUTE FUNCTION public.notify_inference_pool_change();

-- OAuth credentials are shared by control API replicas; MCP has no sessions.
CREATE TABLE mcp_oauth_clients (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    redirect_uris JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE mcp_oauth_grants (
    id UUID PRIMARY KEY,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    client_id TEXT NOT NULL REFERENCES mcp_oauth_clients(id) ON DELETE CASCADE,
    resource TEXT NOT NULL,
    scope TEXT NOT NULL,
    redirect_uri TEXT NOT NULL,
    code_hash TEXT NOT NULL UNIQUE,
    code_challenge TEXT NOT NULL,
    code_expires_at TIMESTAMPTZ NOT NULL,
    code_consumed_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at TIMESTAMPTZ NOT NULL,
    revoked_at TIMESTAMPTZ
);
CREATE INDEX mcp_oauth_grants_user_id ON mcp_oauth_grants(user_id);
CREATE INDEX mcp_oauth_grants_client_id ON mcp_oauth_grants(client_id);

CREATE TABLE mcp_oauth_tokens (
    token_hash TEXT PRIMARY KEY,
    grant_id UUID NOT NULL REFERENCES mcp_oauth_grants(id) ON DELETE CASCADE,
    kind TEXT NOT NULL CHECK (kind IN ('access', 'refresh')),
    expires_at TIMESTAMPTZ NOT NULL,
    consumed_at TIMESTAMPTZ
);
CREATE INDEX mcp_oauth_tokens_grant_id ON mcp_oauth_tokens(grant_id);
CREATE INDEX mcp_oauth_tokens_access_expires_at ON mcp_oauth_tokens(expires_at)
WHERE kind = 'access';

ALTER TABLE ONLY public.session_attachment_placement_intents
    ADD CONSTRAINT session_attachment_placement_intents_adoption_source_binding_id_fkey
    FOREIGN KEY (adoption_source_binding_id) REFERENCES public.context_materialization_bindings(id);

CREATE TABLE public.runtime_call_input_lineage (
    runtime_call_id uuid NOT NULL REFERENCES public.runtime_calls(id) ON DELETE CASCADE,
    input_path text NOT NULL,
    source_execution_output_id uuid,
    artifact_id uuid,
    upload_id uuid REFERENCES public.artifact_uploads(id),
    PRIMARY KEY (runtime_call_id, input_path),
    CONSTRAINT ck_runtime_call_input_lineage_owner CHECK (num_nonnulls(source_execution_output_id, artifact_id, upload_id) = 1),
    CONSTRAINT ck_runtime_call_input_lineage_path CHECK (length(input_path) > 0)
);
CREATE INDEX ix_runtime_call_input_lineage_output ON public.runtime_call_input_lineage(source_execution_output_id);
CREATE INDEX ix_runtime_call_input_lineage_artifact ON public.runtime_call_input_lineage(artifact_id);
CREATE INDEX ix_runtime_call_input_lineage_upload ON public.runtime_call_input_lineage(upload_id);

-- Typed output leaves retain content and artifact ownership independently of shape.
CREATE TABLE public.execution_output_references (
    execution_output_id uuid NOT NULL REFERENCES public.execution_outputs(id) ON DELETE CASCADE,
    path text NOT NULL,
    artifact_id uuid REFERENCES public.artifacts(id) ON DELETE CASCADE,
    content_hash character varying(64),
    PRIMARY KEY (execution_output_id, path),
    CHECK (artifact_id IS NOT NULL OR content_hash IS NOT NULL)
);
CREATE INDEX ix_execution_output_references_artifact ON public.execution_output_references (artifact_id) WHERE artifact_id IS NOT NULL;
CREATE INDEX ix_execution_output_references_content ON public.execution_output_references (content_hash) WHERE content_hash IS NOT NULL;

ALTER TABLE public.run_input_lineage ADD CONSTRAINT run_input_lineage_upload_id_key UNIQUE (upload_id);
ALTER TABLE public.run_input_lineage ADD CONSTRAINT run_input_lineage_upload_id_fkey FOREIGN KEY (upload_id) REFERENCES public.artifact_uploads(id);

-- Source pins and managed JSON ownership for prepared worker inputs.
CREATE TABLE public.execution_input_lineage (
    execution_attempt_id uuid NOT NULL REFERENCES public.execution_attempts(id) ON DELETE CASCADE,
    input_path text NOT NULL CHECK (left(input_path, 1) = '/'),
    source_execution_output_id uuid,
    upload_id uuid UNIQUE REFERENCES public.artifact_uploads(id),
    CHECK (num_nonnulls(source_execution_output_id, upload_id) = 1),
    PRIMARY KEY (execution_attempt_id, input_path)
);
CREATE INDEX ix_execution_input_lineage_source ON public.execution_input_lineage(source_execution_output_id);

-- Inspector state is independent of Python discovery and Git freshness.
CREATE TABLE public.live_inspector_catalogs (
    materialization_binding_id uuid PRIMARY KEY REFERENCES public.context_materialization_bindings(id) ON DELETE CASCADE,
    authoring_context_id uuid NOT NULL REFERENCES public.authoring_contexts(id) ON DELETE CASCADE,
    compute_endpoint_id uuid NOT NULL REFERENCES public.compute_endpoints(id) ON DELETE CASCADE,
    connection_generation bigint NOT NULL CHECK (connection_generation > 0),
    observation_sequence bigint NOT NULL CHECK (observation_sequence > 0),
    payload jsonb NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);

-- A claim owns an attachment operation. These rows record the exact checkouts
-- it reserves, including destinations that do not have a binding yet.
-- Admission serializes the short check/insert transaction on compute_endpoints;
-- the durable exclusion is only for the same (context, endpoint) checkout.
CREATE TABLE public.attachment_mutation_checkouts (
    claim_id uuid NOT NULL REFERENCES public.session_attachment_mutation_claims(id) ON DELETE CASCADE,
    authoring_context_id uuid NOT NULL REFERENCES public.authoring_contexts(id) ON DELETE CASCADE,
    compute_endpoint_id uuid NOT NULL REFERENCES public.compute_endpoints(id) ON DELETE CASCADE,
    connection_generation bigint NOT NULL CHECK (connection_generation > 0),
    materialization_binding_id uuid REFERENCES public.context_materialization_bindings(id),
    created_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    PRIMARY KEY (claim_id, authoring_context_id, compute_endpoint_id)
);
CREATE INDEX ix_attachment_mutation_checkouts_checkout
    ON public.attachment_mutation_checkouts (authoring_context_id, compute_endpoint_id);

-- Exact execution provenance and per-attempt registration identity.
ALTER TABLE public.execution_attempts
    ADD CONSTRAINT execution_attempts_producer_identity_key UNIQUE (id, run_id, node_id);
-- Producer attempt identity is validated at registration and retained as provenance
-- after Run/attempt deletion; it does not control artifact lifetime.
ALTER TABLE public.artifacts
    ADD CONSTRAINT artifacts_producer_scope_check
    CHECK (producer_attempt_id IS NULL OR (run_id IS NOT NULL AND node_id IS NOT NULL));
CREATE UNIQUE INDEX uq_artifacts_content_attempt ON public.artifacts (content_hash, producer_attempt_id)
    WHERE content_hash IS NOT NULL AND producer_attempt_id IS NOT NULL;
CREATE UNIQUE INDEX uq_artifacts_external_attempt ON public.artifacts (external_uri, provider_connection_id, producer_attempt_id)
    WHERE content_hash IS NULL AND producer_attempt_id IS NOT NULL;
CREATE INDEX ix_artifacts_producer_attempt ON public.artifacts (producer_attempt_id);
CREATE INDEX ix_execution_attempts_input_artifacts ON public.execution_attempts USING gin (input_artifact_ids);

-- Canonical Run-artifact relationships, shared by retention and inspector admission.
-- Each row is an exact relationship, never authority over a producer's other artifacts.
CREATE VIEW public.run_artifact_scope AS
SELECT artifact.id AS artifact_id, artifact.run_id, artifact.node_id
FROM public.artifacts artifact WHERE artifact.run_id IS NOT NULL
UNION
SELECT reference.artifact_id, output.run_id, output.node_id
FROM public.execution_outputs output
JOIN public.execution_output_references reference ON reference.execution_output_id = output.id
WHERE output.deleted_at IS NULL AND reference.artifact_id IS NOT NULL
UNION
-- Worker preparation records the artifacts actually resolved for this attempt.
SELECT artifact.id, attempt.run_id, attempt.node_id
FROM public.execution_attempts attempt
CROSS JOIN LATERAL jsonb_array_elements_text(attempt.input_artifact_ids) input_artifact(id)
JOIN public.artifacts artifact ON artifact.id = input_artifact.id::uuid
UNION
-- Launch inputs are available before an attempt is dispatched, including nested
-- artifact leaves of an explicitly selected execution output.
SELECT artifact.id, input.run_id, NULL::text
FROM public.run_input_lineage input
JOIN public.artifacts artifact ON artifact.id = input.artifact_id
UNION
SELECT reference.artifact_id, input.run_id, NULL::text
FROM public.run_input_lineage input
JOIN public.execution_output_references reference ON reference.execution_output_id = input.source_execution_output_id
WHERE reference.artifact_id IS NOT NULL
UNION
-- Dynamic calls have their own admitted input lineage under the parent attempt.
SELECT artifact.id, attempt.run_id, attempt.node_id
FROM public.runtime_call_input_lineage input
JOIN public.runtime_calls call ON call.id = input.runtime_call_id
JOIN public.execution_attempts attempt ON attempt.id = call.parent_execution_attempt_id
JOIN public.artifacts artifact ON artifact.id = input.artifact_id
UNION
SELECT reference.artifact_id, attempt.run_id, attempt.node_id
FROM public.runtime_call_input_lineage input
JOIN public.runtime_calls call ON call.id = input.runtime_call_id
JOIN public.execution_attempts attempt ON attempt.id = call.parent_execution_attempt_id
JOIN public.execution_output_references reference ON reference.execution_output_id = input.source_execution_output_id
WHERE reference.artifact_id IS NOT NULL;
-- Lab-wide notes. Revisions own content; the note row selects current knowledge.
CREATE TABLE public.notes (
    id uuid PRIMARY KEY,
    lab_id uuid NOT NULL REFERENCES public.labs(id) ON DELETE CASCADE,
    namespace text NOT NULL CHECK (char_length(btrim(namespace)) BETWEEN 1 AND 100 AND namespace = btrim(namespace)),
    created_by_user_id uuid NOT NULL REFERENCES public.users(id),
    created_at timestamptz NOT NULL DEFAULT now(),
    current_revision bigint NOT NULL DEFAULT 1 CHECK (current_revision > 0),
    UNIQUE (id, lab_id)
);

CREATE TABLE public.note_revisions (
    note_id uuid NOT NULL REFERENCES public.notes(id) ON DELETE CASCADE,
    revision bigint NOT NULL CHECK (revision > 0),
    title text NOT NULL CHECK (char_length(btrim(title)) BETWEEN 1 AND 255),
    body text NOT NULL CHECK (char_length(body) <= 1000000),
    edited_by_user_id uuid NOT NULL REFERENCES public.users(id),
    created_at timestamptz NOT NULL DEFAULT now(),
    search_document tsvector GENERATED ALWAYS AS (
        to_tsvector('english'::regconfig, title || ' ' || body)
    ) STORED,
    PRIMARY KEY (note_id, revision)
);

ALTER TABLE public.notes ADD CONSTRAINT notes_current_revision_fkey
    FOREIGN KEY (id, current_revision) REFERENCES public.note_revisions(note_id, revision)
    DEFERRABLE INITIALLY DEFERRED;

CREATE TABLE public.note_revision_targets (
    note_id uuid NOT NULL,
    revision bigint NOT NULL,
    lab_id uuid NOT NULL,
    target_type text NOT NULL CHECK (target_type IN ('note', 'session', 'agent', 'run', 'artifact', 'gate', 'inspector')),
    target_id uuid NOT NULL,
    PRIMARY KEY (note_id, revision, target_type, target_id),
    FOREIGN KEY (note_id, revision) REFERENCES public.note_revisions(note_id, revision) ON DELETE CASCADE,
    FOREIGN KEY (note_id, lab_id) REFERENCES public.notes(id, lab_id) ON DELETE CASCADE
);

CREATE INDEX notes_lab_idx ON public.notes(lab_id, id);
CREATE INDEX notes_lab_namespace_idx ON public.notes(lab_id, namespace);
CREATE INDEX note_revisions_search_idx ON public.note_revisions USING gin(search_document);
CREATE INDEX note_revision_targets_lookup_idx
    ON public.note_revision_targets(lab_id, target_type, target_id, note_id, revision);
-- Personal agent-memory access, independent of human notes permissions.
CREATE TABLE public.lab_memory_preferences (
    lab_id uuid NOT NULL REFERENCES public.labs(id) ON DELETE CASCADE,
    user_id uuid NOT NULL REFERENCES public.users(id) ON DELETE CASCADE,
    memory_access_disabled boolean NOT NULL DEFAULT false,
    PRIMARY KEY (lab_id, user_id)
);

-- Retired contexts remain immutable historical identities. Only active contexts
-- occupy a repository branch name; cleanup continues to address the old binding.
ALTER TABLE public.authoring_contexts
    ADD COLUMN retired_at timestamptz,
    ADD COLUMN retirement_operation_id uuid,
    ADD CONSTRAINT ck_authoring_context_retirement
        CHECK ((retired_at IS NULL) = (retirement_operation_id IS NULL));
ALTER TABLE public.authoring_contexts DROP CONSTRAINT uq_authoring_contexts_workspace_branch;
CREATE UNIQUE INDEX uq_authoring_contexts_workspace_branch
    ON public.authoring_contexts (workspace_id, branch_name) WHERE retired_at IS NULL;
CREATE UNIQUE INDEX uq_authoring_context_retirement_operation
    ON public.authoring_contexts (retirement_operation_id) WHERE retirement_operation_id IS NOT NULL;

-- The binding remains the durable owner of a pending physical cleanup. The
-- existing endpoint command journal owns command delivery and terminal results.
ALTER TABLE public.context_materialization_bindings
    ADD COLUMN retirement_command_id uuid,
    ADD COLUMN retirement_cleanup_completed_at timestamptz;
CREATE INDEX ix_context_materialization_retirement_command
    ON public.context_materialization_bindings (retirement_command_id)
    WHERE retirement_command_id IS NOT NULL;

-- Immutable user principal keys survive account erasure for historical endpoint attribution.
COMMENT ON COLUMN public.compute_identities.owner_user_id IS 'Immutable owning user principal; retained after user deletion. Current membership authorizes use.';
CREATE INDEX ix_compute_identities_owner_user_id ON public.compute_identities (owner_user_id);

-- Live admission work is independent of completed run history.
CREATE INDEX ix_execution_attempts_run_live_claims
    ON public.execution_attempts (run_id)
    WHERE status IN ('dispatched', 'running', 'killing') AND dispatch_id IS NOT NULL;

-- These predicates match the scheduler's decision queries. Completed history
-- must not be scanned to find the next active or blocked child.
CREATE INDEX ix_execution_attempts_parent_blocked
    ON execution_attempts (parent_attempt_id, node_id, attempt_number)
    WHERE status IN ('failed', 'killed') OR (status = 'skipped' AND resolution = 'dep_failed');
CREATE INDEX ix_execution_attempts_parent_unsettled
    ON execution_attempts (parent_attempt_id, node_id, attempt_number)
    WHERE status <> 'succeeded';

CREATE INDEX ix_execution_attempts_run_pending
    ON execution_attempts (run_id)
    WHERE status NOT IN ('succeeded', 'failed', 'killed', 'skipped');
CREATE INDEX ix_execution_attempts_run_failure
    ON execution_attempts (run_id, (CASE status WHEN 'failed' THEN 0 WHEN 'killed' THEN 1 ELSE 2 END),
                           (created_at IS NULL), COALESCE(created_at, 'epoch'::timestamptz), node_id, attempt_number, id)
    WHERE status IN ('failed', 'killed') OR (status = 'skipped' AND resolution <> 'skipped');

CREATE INDEX ix_runtime_calls_parent_completion_blockers
    ON runtime_calls (parent_execution_attempt_id,
                      (CASE WHEN state IN ('pending', 'running') THEN 0 ELSE 1 END), id)
    WHERE state IN ('pending', 'running') OR result_consumed_at IS NULL;

CREATE INDEX ix_execution_attempts_call_unfinished
    ON execution_attempts (runtime_call_id, node_id, attempt_number)
    WHERE status NOT IN ('succeeded', 'failed', 'killed', 'skipped');

CREATE INDEX ix_execution_attempts_run_tick
    ON execution_attempts (run_id, id)
    WHERE status IN ('pending', 'context_pending')
       OR (status = 'running' AND (materialized_node #>> '{kind,role}' = 'expander'
           OR pending_expansion IS NOT NULL OR expansion_state IS NOT NULL));

CREATE INDEX ix_execution_attempts_run_cancelable
    ON execution_attempts (run_id, node_id, attempt_number)
    WHERE status IN ('pending', 'context_pending', 'pending_placement', 'dispatched', 'running');
CREATE INDEX ix_execution_attempts_run_unconfirmed_cancellation
    ON execution_attempts (run_id)
    WHERE kill_error = 'unconfirmed_cancellation';
CREATE INDEX ix_runtime_calls_parent_uncanceled
    ON runtime_calls (parent_execution_attempt_id, id)
    WHERE state IN ('pending', 'running') AND cancel_requested_at IS NULL;

-- Map progress belongs to the parent. Ordered item bindings are separate
-- bounded rows, so a parent read never pulls the entire map into memory.
CREATE TABLE execution_map_items (
    parent_attempt_id uuid NOT NULL REFERENCES execution_attempts(id) ON DELETE CASCADE,
    item_index bigint NOT NULL CHECK (item_index >= 0),
    child_node_ids text[] NOT NULL,
    outputs jsonb NOT NULL CHECK (jsonb_typeof(outputs) = 'object'),
    PRIMARY KEY (parent_attempt_id, item_index)
);
CREATE INDEX ix_execution_map_items_children ON execution_map_items USING gin (child_node_ids);

-- List pages are ordinary retained outputs. The two relationships below own
-- ordering and reuse; there is no separate collection counter or coordinator.
ALTER TABLE public.execution_outputs ADD COLUMN is_list_page boolean NOT NULL DEFAULT false;
CREATE TABLE public.execution_output_list_pages (
    list_output_id uuid NOT NULL REFERENCES public.execution_outputs(id) ON DELETE CASCADE,
    start_index bigint NOT NULL CHECK (start_index >= 0),
    item_count integer NOT NULL CHECK (item_count > 0),
    page_output_id uuid NOT NULL UNIQUE REFERENCES public.execution_outputs(id),
    PRIMARY KEY (list_output_id, start_index),
    CHECK (list_output_id <> page_output_id)
);
CREATE TABLE public.execution_output_value_links (
    execution_output_id uuid NOT NULL REFERENCES public.execution_outputs(id) ON DELETE CASCADE,
    path text NOT NULL,
    source_execution_output_id uuid NOT NULL REFERENCES public.execution_outputs(id),
    PRIMARY KEY (execution_output_id, path),
    CHECK (execution_output_id <> source_execution_output_id)
);
CREATE INDEX ix_execution_output_value_links_source
    ON public.execution_output_value_links (source_execution_output_id);

CREATE INDEX ix_execution_outputs_public_run_created
    ON public.execution_outputs (run_id, created_at DESC, id DESC) WHERE NOT is_list_page;
CREATE INDEX ix_execution_outputs_public_run_node_name
    ON public.execution_outputs (run_id, node_id, output_name, created_at DESC, id DESC) WHERE NOT is_list_page;
CREATE INDEX ix_execution_outputs_public_attempt
    ON public.execution_outputs (execution_attempt_id, created_at, id) WHERE NOT is_list_page;

-- Replaying a call's initial materialization never reads its descendants or retries.
CREATE INDEX ix_execution_attempts_call_initial_children
    ON execution_attempts (runtime_call_id, parent_attempt_id, node_id)
    WHERE runtime_call_id IS NOT NULL AND attempt_number = 1;

-- Optional observations for future model calls. Existing turns remain unknown.
CREATE TABLE session_turn_diagnostics (
    turn_id uuid PRIMARY KEY REFERENCES session_turns(id) ON DELETE CASCADE,
    request_model_key varchar(255) NOT NULL CHECK (length(request_model_key) > 0),
    request_started_at timestamptz NOT NULL,
    system_prefix_sha256 text NOT NULL CHECK (system_prefix_sha256 ~ '^[0-9a-f]{64}$'),
    tool_schema_sha256 text NOT NULL CHECK (tool_schema_sha256 ~ '^[0-9a-f]{64}$'),
    tool_count integer NOT NULL CHECK (tool_count >= 0),
    usage_reported boolean NOT NULL,
    cache_read_tokens_reported boolean NOT NULL,
    cache_write_tokens_reported boolean NOT NULL,
    provider_request_id varchar(256),
    provider_response_id varchar(256),
    response_model_key varchar(256),
    CHECK (usage_reported OR (NOT cache_read_tokens_reported AND NOT cache_write_tokens_reported))
);

-- Durable Kubernetes supervision.
-- Kubernetes installation configuration is independent of any runner process.
ALTER TABLE compute_endpoints ADD COLUMN kubernetes_config jsonb;
ALTER TABLE compute_endpoints ADD CONSTRAINT ck_compute_endpoints_kubernetes_config
    CHECK (kubernetes_config IS NULL OR (kind = 'runner' AND jsonb_typeof(kubernetes_config) = 'object'));

-- An attempt can retire or retry before its previous Job has been deleted.
-- Deliberately do not cascade these records with attempts/runs: cleanup must
-- survive their removal. Endpoint/backend deletion is restricted until their
-- resource records have been explicitly retired.
CREATE TABLE kubernetes_dispatches (
    dispatch_id text PRIMARY KEY,
    execution_attempt_id uuid NOT NULL,
    compute_endpoint_id uuid NOT NULL REFERENCES compute_endpoints(id),
    compute_endpoint_backend_id uuid NOT NULL REFERENCES compute_endpoint_backends(id),
    cluster text NOT NULL CHECK (cluster <> ''),
    namespace text NOT NULL CHECK (namespace <> ''),
    job_name text NOT NULL CHECK (job_name <> ''),
    job_uid text CHECK (job_uid IS NULL OR job_uid <> ''),
    worker_configuration jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(worker_configuration) = 'object'),
    placement jsonb NOT NULL CHECK (jsonb_typeof(placement) = 'object'),
    launch_assignment bytea,
    cleanup_requested_at timestamptz,
    cleanup_completed_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT ck_kubernetes_dispatches_cleanup
        CHECK (cleanup_completed_at IS NULL OR cleanup_requested_at IS NOT NULL),
    CONSTRAINT uq_kubernetes_dispatches_job UNIQUE (cluster, namespace, job_name)
);
CREATE INDEX ix_kubernetes_dispatches_pending
    ON kubernetes_dispatches (compute_endpoint_id, dispatch_id)
    WHERE cleanup_completed_at IS NULL;
CREATE INDEX ix_kubernetes_dispatches_attempt
    ON kubernetes_dispatches (execution_attempt_id);

-- Canonical leased run scheduler.
-- Apply with serving processes stopped. This is the only run-scheduling queue;
-- the candidate's exact migration-head boot gate rejects pre-cutover binaries.
CREATE TABLE run_schedules (
    run_id uuid PRIMARY KEY REFERENCES runs(id) ON DELETE CASCADE,
    owner_process_id uuid,
    generation bigint NOT NULL DEFAULT 0 CHECK (generation >= 0),
    lease_expires_at timestamptz,
    next_tick_at timestamptz,
    wake_generation bigint NOT NULL DEFAULT 0 CHECK (wake_generation >= 0),
    consecutive_errors integer NOT NULL DEFAULT 0 CHECK (consecutive_errors BETWEEN 0 AND 31),
    available_at timestamptz GENERATED ALWAYS AS (
        CASE WHEN next_tick_at IS NULL THEN NULL
             WHEN owner_process_id IS NULL THEN next_tick_at
             ELSE GREATEST(next_tick_at, lease_expires_at) END
    ) STORED,
    CHECK ((owner_process_id IS NULL) = (lease_expires_at IS NULL)),
    CHECK (owner_process_id IS NULL OR next_tick_at IS NOT NULL)
);
CREATE INDEX run_schedules_available_idx ON run_schedules (available_at, run_id)
    WHERE available_at IS NOT NULL;

-- Wakeups are part of the mutation transaction, including mutations accepted by
-- another replica. The generation prevents an idle/terminal acknowledgement
-- from erasing work committed while its owner was ticking.
CREATE FUNCTION wake_run_schedule(target_run_id uuid) RETURNS void
LANGUAGE sql AS $$
    UPDATE run_schedules schedule
    SET next_tick_at = LEAST(schedule.next_tick_at, clock_timestamp()),
        wake_generation = schedule.wake_generation + 1
    FROM runs
    WHERE schedule.run_id = target_run_id AND runs.id = schedule.run_id
      AND runs.status IN ('running', 'paused', 'killing', 'failed', 'killed');
$$;

CREATE FUNCTION schedule_run_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_TABLE_NAME = 'runs' THEN
        IF TG_OP = 'INSERT' THEN
            INSERT INTO run_schedules (run_id) VALUES (NEW.id);
        END IF;
        PERFORM wake_run_schedule(NEW.id);
    ELSE
        PERFORM wake_run_schedule(NEW.run_id);
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER schedule_run_insert AFTER INSERT ON runs
    FOR EACH ROW EXECUTE FUNCTION schedule_run_change();
CREATE TRIGGER schedule_run_update AFTER UPDATE OF status, held_nodes, pause_gate ON runs
    FOR EACH ROW WHEN (
        ROW(OLD.status, OLD.held_nodes, OLD.pause_gate)
        IS DISTINCT FROM ROW(NEW.status, NEW.held_nodes, NEW.pause_gate)
    ) EXECUTE FUNCTION schedule_run_change();

CREATE TRIGGER schedule_attempt_insert AFTER INSERT ON execution_attempts
    FOR EACH ROW EXECUTE FUNCTION schedule_run_change();
CREATE TRIGGER schedule_attempt_update AFTER UPDATE OF
    status, resolution, pending_expansion, expansion_state, node_inputs, node_config,
    materialized_node, effective_cache_key ON execution_attempts
    FOR EACH ROW WHEN (
        ROW(OLD.status, OLD.resolution, OLD.pending_expansion, OLD.expansion_state,
            OLD.node_inputs, OLD.node_config, OLD.materialized_node, OLD.effective_cache_key)
        IS DISTINCT FROM
        ROW(NEW.status, NEW.resolution, NEW.pending_expansion, NEW.expansion_state,
            NEW.node_inputs, NEW.node_config, NEW.materialized_node, NEW.effective_cache_key)
    ) EXECUTE FUNCTION schedule_run_change();

CREATE TRIGGER schedule_runtime_call_insert AFTER INSERT ON runtime_calls
    FOR EACH ROW EXECUTE FUNCTION schedule_run_change();
CREATE TRIGGER schedule_runtime_call_update AFTER UPDATE OF version ON runtime_calls
    FOR EACH ROW WHEN (OLD.version IS DISTINCT FROM NEW.version)
    EXECUTE FUNCTION schedule_run_change();

CREATE TRIGGER schedule_policy_progress AFTER UPDATE OF applied_sequence ON run_policy_state
    FOR EACH ROW WHEN (OLD.applied_sequence IS DISTINCT FROM NEW.applied_sequence)
    EXECUTE FUNCTION schedule_run_change();

CREATE TRIGGER schedule_output_insert AFTER INSERT ON execution_outputs
    FOR EACH ROW EXECUTE FUNCTION schedule_run_change();
CREATE TRIGGER schedule_output_update AFTER UPDATE OF value, deleted_at ON execution_outputs
    FOR EACH ROW WHEN (
        ROW(OLD.value, OLD.deleted_at) IS DISTINCT FROM ROW(NEW.value, NEW.deleted_at)
    ) EXECUTE FUNCTION schedule_run_change();

CREATE TABLE public.gate_run_action_deliveries (
    gate_firing_id uuid NOT NULL,
    action_index integer NOT NULL,
    run_id uuid NOT NULL,
    status character varying(32) NOT NULL DEFAULT 'pending',
    result jsonb NOT NULL DEFAULT '{}'::jsonb,
    retry_count integer NOT NULL DEFAULT 0,
    retry_after timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (gate_firing_id, action_index, run_id),
    FOREIGN KEY (gate_firing_id, action_index)
        REFERENCES public.gate_firing_actions(gate_firing_id, action_index) ON DELETE CASCADE,
    CONSTRAINT ck_gate_run_delivery_status CHECK (status IN ('pending', 'succeeded', 'skipped', 'failed')),
    CONSTRAINT ck_gate_run_delivery_result CHECK (jsonb_typeof(result) = 'object'),
    CONSTRAINT ck_gate_run_delivery_retry CHECK (retry_count >= 0)
);
CREATE INDEX ix_gate_run_deliveries_pending ON public.gate_run_action_deliveries
    (retry_after, created_at, gate_firing_id, action_index, run_id) WHERE status = 'pending';

-- Canonical resource identity and deletion lifecycle.
CREATE TABLE public.reference_targets (
    target_type text NOT NULL CHECK (target_type IN ('note', 'session', 'agent', 'run', 'artifact', 'gate', 'inspector')),
    target_id uuid NOT NULL,
    lab_id uuid NOT NULL REFERENCES public.labs(id) ON DELETE CASCADE,
    label text NOT NULL,
    owner_user_id uuid REFERENCES public.users(id) ON DELETE CASCADE,
    controller_run_id uuid,
    deleted boolean NOT NULL DEFAULT false,
    PRIMARY KEY (target_type, target_id),
    CONSTRAINT reference_targets_private_owner CHECK (
        (target_type IN ('agent', 'inspector')) = (owner_user_id IS NOT NULL)
    ),
    CONSTRAINT reference_targets_controller CHECK (controller_run_id IS NULL OR target_type = 'agent')
);
CREATE INDEX reference_targets_lab_idx ON public.reference_targets (lab_id);

-- The resource tables own live facts. Their transactionally maintained target
-- projection keeps the last authorized identity after physical deletion.
CREATE VIEW public.reference_target_sources AS
    SELECT 'note'::text AS target_type, n.id AS target_id, n.lab_id,
           COALESCE(r.title, 'Note')::text AS label,
           NULL::uuid AS owner_user_id, NULL::uuid AS controller_run_id
    FROM public.notes n LEFT JOIN public.note_revisions r
      ON r.note_id = n.id AND r.revision = n.current_revision
    UNION ALL
    SELECT 'session', id, lab_id, title::text, NULL::uuid, NULL::uuid
    FROM public.athena_sessions
    UNION ALL
    SELECT 'agent', a.id, s.lab_id,
           COALESCE(NULLIF(a.title, ''), 'Agent ' || a.ordinal::text),
           a.user_id, a.controller_run_id
    FROM public.session_transcripts a JOIN public.athena_sessions s ON s.id = a.session_id
    UNION ALL
    SELECT 'run', id, lab_id, COALESCE(name, 'Run #' || run_number::text), NULL::uuid, NULL::uuid
    FROM public.runs
    UNION ALL
    SELECT 'artifact', id, lab_id, name::text, NULL::uuid, NULL::uuid
    FROM public.artifacts
    UNION ALL
    SELECT 'gate', g.id, r.lab_id, g.name::text, NULL::uuid, NULL::uuid
    FROM public.gates g JOIN public.runs r ON r.id = g.run_id
    UNION ALL
    SELECT 'inspector', i.id, s.lab_id, COALESCE(i.display_name, i.package_name)::text,
           a.user_id, NULL::uuid
    FROM public.overlay_inspectors i
    JOIN public.session_attachments a ON a.id = i.attachment_id
    JOIN public.athena_sessions s ON s.id = a.session_id;

INSERT INTO public.reference_targets (target_type, target_id, lab_id, label, owner_user_id, controller_run_id)
SELECT target_type, target_id, lab_id, label, owner_user_id, controller_run_id
FROM public.reference_target_sources;

CREATE FUNCTION public.sync_reference_target() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    identity uuid;
BEGIN
    IF TG_OP = 'DELETE' THEN
        -- Parent rows may already be gone during cascading deletion. All scope
        -- and private ownership facts were captured while the resource existed.
        UPDATE public.reference_targets SET deleted = true
        WHERE target_type = TG_ARGV[0] AND target_id = OLD.id;
        RETURN OLD;
    END IF;

    IF TG_TABLE_NAME = 'note_revisions' THEN
        identity := NEW.note_id;
    ELSE
        identity := NEW.id;
    END IF;
    IF EXISTS (SELECT 1 FROM public.reference_targets
               WHERE target_type = TG_ARGV[0] AND target_id = identity AND deleted) THEN
        RAISE EXCEPTION 'A deleted reference target identity cannot be reused';
    END IF;
    INSERT INTO public.reference_targets (target_type, target_id, lab_id, label, owner_user_id, controller_run_id)
    SELECT target_type, target_id, lab_id, label, owner_user_id, controller_run_id
    FROM public.reference_target_sources
    WHERE target_type = TG_ARGV[0] AND target_id = identity
    ON CONFLICT (target_type, target_id) DO UPDATE
    SET lab_id = EXCLUDED.lab_id, label = EXCLUDED.label,
        owner_user_id = EXCLUDED.owner_user_id, controller_run_id = EXCLUDED.controller_run_id
    WHERE (reference_targets.lab_id, reference_targets.label, reference_targets.owner_user_id, reference_targets.controller_run_id)
       IS DISTINCT FROM (EXCLUDED.lab_id, EXCLUDED.label, EXCLUDED.owner_user_id, EXCLUDED.controller_run_id);
    RETURN NEW;
END;
$$;

CREATE TRIGGER notes_reference_target
    AFTER INSERT OR UPDATE OF lab_id, current_revision OR DELETE ON public.notes
    FOR EACH ROW EXECUTE FUNCTION public.sync_reference_target('note');
CREATE TRIGGER note_revisions_reference_target
    AFTER INSERT OR UPDATE OF title ON public.note_revisions
    FOR EACH ROW EXECUTE FUNCTION public.sync_reference_target('note');
CREATE TRIGGER sessions_reference_target
    AFTER INSERT OR UPDATE OF lab_id, title OR DELETE ON public.athena_sessions
    FOR EACH ROW EXECUTE FUNCTION public.sync_reference_target('session');
CREATE TRIGGER agents_reference_target
    AFTER INSERT OR UPDATE OF session_id, user_id, ordinal, title, starter_preview, controller_run_id OR DELETE ON public.session_transcripts
    FOR EACH ROW EXECUTE FUNCTION public.sync_reference_target('agent');
CREATE TRIGGER runs_reference_target
    AFTER INSERT OR UPDATE OF lab_id, name, run_number OR DELETE ON public.runs
    FOR EACH ROW EXECUTE FUNCTION public.sync_reference_target('run');
CREATE TRIGGER artifacts_reference_target
    AFTER INSERT OR UPDATE OF lab_id, name OR DELETE ON public.artifacts
    FOR EACH ROW EXECUTE FUNCTION public.sync_reference_target('artifact');
CREATE TRIGGER gates_reference_target
    AFTER INSERT OR UPDATE OF run_id, name OR DELETE ON public.gates
    FOR EACH ROW EXECUTE FUNCTION public.sync_reference_target('gate');
CREATE TRIGGER inspectors_reference_target
    AFTER INSERT OR UPDATE OF attachment_id, package_name, display_name OR DELETE ON public.overlay_inspectors
    FOR EACH ROW EXECUTE FUNCTION public.sync_reference_target('inspector');

CREATE TABLE public.placement_queue_counts (
    compute_pool_id uuid NOT NULL REFERENCES public.compute_pools(id) ON DELETE CASCADE,
    resource_class text NOT NULL CHECK (resource_class IN ('cpu', 'gpu')),
    backend_mask integer NOT NULL CHECK (backend_mask BETWEEN 0 AND 7),
    depth bigint NOT NULL CHECK (depth >= 0),
    PRIMARY KEY (compute_pool_id, resource_class, backend_mask)
);

-- This is the telemetry projection, shared by counters and emitted events.
-- It does not match resources or choose placement capabilities.
CREATE FUNCTION public.placement_queue_dimensions(environment jsonb, placement jsonb)
RETURNS TABLE(resource_class text, backend_mask integer, backends text[])
LANGUAGE plpgsql IMMUTABLE ROWS 1 AS $$
DECLARE
    gpu jsonb;
    resolved jsonb;
    backend_value jsonb;
    backend text;
    from_environment boolean := false;
BEGIN
    resource_class := 'cpu';
    backend_mask := 0;
    backends := ARRAY[]::text[];
    gpu := environment #> '{resources,gpu}';
    IF jsonb_typeof(gpu) = 'number' AND gpu::text ~ '^-?[0-9]+$' THEN
        IF gpu::text::numeric BETWEEN 1 AND 9223372036854775807 THEN
            resource_class := 'gpu';
        END IF;
    END IF;
    IF placement IS NOT NULL AND jsonb_typeof(placement) <> 'array' THEN
        RAISE EXCEPTION 'placement queue backends must be an array' USING ERRCODE = '22023';
    END IF;
    resolved := placement;
    IF resolved IS NULL OR jsonb_array_length(resolved) = 0 THEN
        IF environment IS NULL OR jsonb_typeof(environment) <> 'object' THEN
            RETURN NEXT;
            RETURN;
        END IF;
        resolved := environment->'backends';
        from_environment := true;
        IF resolved IS NULL OR jsonb_typeof(resolved) <> 'array' THEN
            RAISE EXCEPTION 'placement queue environment requires backend preferences' USING ERRCODE = '22023';
        END IF;
        IF jsonb_array_length(resolved) = 0 THEN
            RAISE EXCEPTION 'placement queue environment requires backend preferences' USING ERRCODE = '22023';
        END IF;
    END IF;
    FOR backend_value IN SELECT jsonb_array_elements(resolved) LOOP
        IF jsonb_typeof(backend_value) <> 'string' THEN
            RAISE EXCEPTION 'placement queue backend must be a string' USING ERRCODE = '22023';
        END IF;
        backend := backend_value #>> '{}';
        IF from_environment THEN
            backend := translate(btrim(backend, E' \t\n\r\x0b\x0c\u0085\u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000'), 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz');
        END IF;
        CASE backend
            WHEN 'process' THEN backend_mask := backend_mask | 1;
            WHEN 'docker' THEN backend_mask := backend_mask | 2;
            WHEN 'kubernetes' THEN backend_mask := backend_mask | 4;
            ELSE RAISE EXCEPTION 'invalid placement queue backend: %', backend USING ERRCODE = '22023';
        END CASE;
        IF NOT from_environment OR NOT backend = ANY(backends) THEN
            backends := array_append(backends, backend);
        END IF;
    END LOOP;
    RETURN NEXT;
END;
$$;

CREATE FUNCTION public.apply_placement_queue_delta(pool_id uuid, class text, mask integer, delta bigint)
RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    -- Pool deletion also sets attempt pool IDs to NULL. Its FK cascade owns
    -- removal of these buckets, regardless of the order of the FK triggers.
    IF delta < 0 AND NOT EXISTS (SELECT 1 FROM public.compute_pools WHERE id = pool_id) THEN
        RETURN;
    END IF;
    IF delta > 0 THEN
        INSERT INTO public.placement_queue_counts (compute_pool_id, resource_class, backend_mask, depth)
        VALUES (pool_id, class, mask, delta)
        ON CONFLICT (compute_pool_id, resource_class, backend_mask)
        DO UPDATE SET depth = placement_queue_counts.depth + EXCLUDED.depth;
    ELSE
        UPDATE public.placement_queue_counts SET depth = depth + delta
        WHERE compute_pool_id = pool_id AND resource_class = class AND backend_mask = mask;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'missing placement queue contribution for pool %', pool_id;
        END IF;
    END IF;
END;
$$;

CREATE FUNCTION public.project_placement_queue_insert_delete()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE contribution record;
BEGIN
    FOR contribution IN
        SELECT attempt.compute_pool_id, dimensions.resource_class, dimensions.backend_mask,
               count(*) * CASE WHEN TG_OP = 'INSERT' THEN 1 ELSE -1 END AS delta
        FROM queue_rows attempt
        CROSS JOIN LATERAL public.placement_queue_dimensions(attempt.node_environment, attempt.placement_backends) dimensions
        WHERE attempt.status = 'pending_placement' AND attempt.compute_pool_id IS NOT NULL
        GROUP BY attempt.compute_pool_id, dimensions.resource_class, dimensions.backend_mask
        ORDER BY attempt.compute_pool_id, dimensions.resource_class, dimensions.backend_mask
    LOOP
        PERFORM public.apply_placement_queue_delta(contribution.compute_pool_id,
            contribution.resource_class, contribution.backend_mask, contribution.delta);
    END LOOP;
    RETURN NULL;
END;
$$;

CREATE FUNCTION public.project_placement_queue_update()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE contribution record;
BEGIN
    FOR contribution IN
        WITH changed AS MATERIALIZED (
            SELECT old_row.compute_pool_id AS old_pool, old_row.status AS old_status,
                   old_row.node_environment AS old_environment, old_row.placement_backends AS old_backends,
                   new_row.compute_pool_id AS new_pool, new_row.status AS new_status,
                   new_row.node_environment AS new_environment, new_row.placement_backends AS new_backends
            FROM old_queue_rows old_row JOIN new_queue_rows new_row USING (id)
            WHERE (old_row.status = 'pending_placement' OR new_row.status = 'pending_placement')
              AND ROW(old_row.status, old_row.compute_pool_id, old_row.node_environment, old_row.placement_backends)
                  IS DISTINCT FROM ROW(new_row.status, new_row.compute_pool_id, new_row.node_environment, new_row.placement_backends)
        ), deltas AS (
            SELECT old_pool AS compute_pool_id, dimensions.resource_class, dimensions.backend_mask, -1 AS delta
            FROM changed
            CROSS JOIN LATERAL public.placement_queue_dimensions(old_environment, old_backends) dimensions
            WHERE old_status = 'pending_placement' AND old_pool IS NOT NULL
            UNION ALL
            SELECT new_pool, dimensions.resource_class, dimensions.backend_mask, 1
            FROM changed
            CROSS JOIN LATERAL public.placement_queue_dimensions(new_environment, new_backends) dimensions
            WHERE new_status = 'pending_placement' AND new_pool IS NOT NULL
        )
        SELECT compute_pool_id, resource_class, backend_mask, sum(delta) AS delta
        FROM deltas GROUP BY compute_pool_id, resource_class, backend_mask
        HAVING sum(delta) <> 0
        ORDER BY compute_pool_id, resource_class, backend_mask
    LOOP
        PERFORM public.apply_placement_queue_delta(contribution.compute_pool_id,
            contribution.resource_class, contribution.backend_mask, contribution.delta);
    END LOOP;
    RETURN NULL;
END;
$$;

CREATE TRIGGER placement_queue_insert AFTER INSERT ON public.execution_attempts
REFERENCING NEW TABLE AS queue_rows FOR EACH STATEMENT
EXECUTE FUNCTION public.project_placement_queue_insert_delete();

CREATE TRIGGER placement_queue_delete AFTER DELETE ON public.execution_attempts
REFERENCING OLD TABLE AS queue_rows FOR EACH STATEMENT
EXECUTE FUNCTION public.project_placement_queue_insert_delete();

CREATE TRIGGER placement_queue_update AFTER UPDATE ON public.execution_attempts
REFERENCING OLD TABLE AS old_queue_rows NEW TABLE AS new_queue_rows FOR EACH STATEMENT
EXECUTE FUNCTION public.project_placement_queue_update();

CREATE FUNCTION public.notify_endpoint_command_work() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.accepted_at IS NULL AND NEW.completed_at IS NULL AND
       (TG_OP = 'INSERT' OR
        (NEW.target_connection_generation, NEW.accepted_at, NEW.completed_at)
        IS DISTINCT FROM
        (OLD.target_connection_generation, OLD.accepted_at, OLD.completed_at)) THEN
        PERFORM pg_notify('athena_endpoint_commands', NEW.compute_endpoint_id::text);
    END IF;
    IF NEW.completed_at IS NOT NULL AND
       (TG_OP = 'INSERT' OR OLD.completed_at IS DISTINCT FROM NEW.completed_at) THEN
        PERFORM pg_notify('athena_endpoint_results', NEW.id::text);
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER endpoint_command_work_changed
    AFTER INSERT OR UPDATE OF target_connection_generation, accepted_at, completed_at
    ON public.compute_endpoint_outbound_commands
    FOR EACH ROW EXECUTE FUNCTION public.notify_endpoint_command_work();

CREATE FUNCTION public.notify_endpoint_registry_change() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        PERFORM pg_notify('athena_endpoint_registry', OLD.id::text);
        RETURN OLD;
    END IF;
    IF TG_OP = 'INSERT' OR
       (NEW.kind, NEW.status, NEW.compute_pool_id, NEW.connection_generation,
        NEW.connection_owner_id, NEW.revoked_at, NEW.connection_lease_expires_at > now())
       IS DISTINCT FROM
       (OLD.kind, OLD.status, OLD.compute_pool_id, OLD.connection_generation,
        OLD.connection_owner_id, OLD.revoked_at, OLD.connection_lease_expires_at > now()) THEN
        PERFORM pg_notify('athena_endpoint_registry', NEW.id::text);
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER endpoint_registry_changed
    AFTER INSERT OR UPDATE OR DELETE ON public.compute_endpoints
    FOR EACH ROW EXECUTE FUNCTION public.notify_endpoint_registry_change();

CREATE FUNCTION public.notify_endpoint_mount_change() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP <> 'INSERT' THEN
        PERFORM pg_notify('athena_endpoint_registry', OLD.compute_endpoint_id::text);
    END IF;
    IF TG_OP <> 'DELETE' THEN
        PERFORM pg_notify('athena_endpoint_registry', NEW.compute_endpoint_id::text);
        RETURN NEW;
    END IF;
    RETURN OLD;
END;
$$;

CREATE TRIGGER endpoint_mount_changed
    AFTER INSERT OR DELETE OR UPDATE OF compute_endpoint_id, workspace_id
    ON public.compute_endpoint_repository_mounts
    FOR EACH ROW EXECUTE FUNCTION public.notify_endpoint_mount_change();

CREATE FUNCTION public.notify_materialization_intent() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.status = 'dispatching' THEN
        IF TG_TABLE_NAME = 'session_attachment_initialization_intents' THEN
            PERFORM pg_notify('athena_endpoint_results', NEW.command_id::text);
        ELSIF NEW.ensure_request_id = NEW.operation_id::text THEN
            PERFORM pg_notify('athena_endpoint_results', NEW.operation_id::text);
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER initialization_intent_ready
    AFTER INSERT OR UPDATE OF status, command_id ON public.session_attachment_initialization_intents
    FOR EACH ROW EXECUTE FUNCTION public.notify_materialization_intent();
CREATE TRIGGER placement_intent_ready
    AFTER INSERT OR UPDATE OF status, ensure_request_id ON public.session_attachment_placement_intents
    FOR EACH ROW EXECUTE FUNCTION public.notify_materialization_intent();

CREATE FUNCTION public.notify_live_event_work() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('athena_live_events', '');
    RETURN NULL;
END;
$$;

CREATE TRIGGER live_event_work_available
    AFTER INSERT ON public.live_event_transport
    FOR EACH STATEMENT EXECUTE FUNCTION public.notify_live_event_work();

CREATE TABLE public.inspector_bundles (
    lab_id uuid NOT NULL REFERENCES public.labs(id) ON DELETE CASCADE,
    revision text NOT NULL CHECK (revision ~ '^[0-9a-f]{64}$'),
    storage_key text NOT NULL,
    size_bytes bigint NOT NULL CHECK (size_bytes > 0),
    manifest jsonb,
    status text NOT NULL CHECK (status IN ('pending', 'validating', 'ready', 'deleting')),
    upload_id uuid NOT NULL UNIQUE,
    endpoint_id uuid REFERENCES public.compute_endpoints(id) ON DELETE SET NULL,
    binding_id uuid REFERENCES public.context_materialization_bindings(id) ON DELETE SET NULL,
    upload_expires_at timestamptz NOT NULL,
    lease_id uuid,
    lease_expires_at timestamptz,
    accounted boolean NOT NULL DEFAULT false,
    retained_until timestamptz NOT NULL DEFAULT (now() + interval '15 minutes'),
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (lab_id, revision),
    CHECK ((lease_id IS NULL) = (lease_expires_at IS NULL)),
    CHECK (status <> 'ready' OR (manifest IS NOT NULL AND accounted))
);
CREATE INDEX ix_inspector_bundles_cleanup ON public.inspector_bundles(status, retained_until, upload_expires_at);

CREATE TABLE public.inspector_bundle_references (
    binding_id uuid NOT NULL REFERENCES public.context_materialization_bindings(id) ON DELETE CASCADE,
    package_name text NOT NULL,
    lab_id uuid NOT NULL,
    revision text NOT NULL,
    is_current boolean NOT NULL DEFAULT true,
    retained_until timestamptz NOT NULL DEFAULT (now() + interval '15 minutes'),
    PRIMARY KEY (binding_id, package_name, revision),
    FOREIGN KEY (lab_id, revision) REFERENCES public.inspector_bundles(lab_id, revision)
);
CREATE UNIQUE INDEX uq_inspector_bundle_reference_current ON public.inspector_bundle_references(binding_id, package_name) WHERE is_current;
CREATE INDEX ix_inspector_bundle_references_content ON public.inspector_bundle_references(lab_id, revision);

CREATE FUNCTION public.notify_run_event_work() RETURNS trigger
    LANGUAGE plpgsql AS $$
DECLARE
    changed_run uuid;
BEGIN
    FOR changed_run IN SELECT DISTINCT run_id FROM appended_events LOOP
        PERFORM pg_notify('athena_run_events', changed_run::text);
    END LOOP;
    IF EXISTS (SELECT 1 FROM appended_events) THEN
        PERFORM pg_notify('athena_run_policy_work', '');
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER run_events_appended
    AFTER INSERT ON public.events
    REFERENCING NEW TABLE AS appended_events
    FOR EACH STATEMENT EXECUTE FUNCTION public.notify_run_event_work();

CREATE FUNCTION public.notify_run_event_retention() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        PERFORM pg_notify('athena_run_events', OLD.run_id::text);
        RETURN OLD;
    END IF;
    IF NEW.retained_from_sequence IS DISTINCT FROM OLD.retained_from_sequence THEN
        PERFORM pg_notify('athena_run_events', NEW.run_id::text);
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER run_event_retention_changed
    AFTER DELETE OR UPDATE OF retained_from_sequence ON public.run_event_heads
    FOR EACH ROW EXECUTE FUNCTION public.notify_run_event_retention();

CREATE FUNCTION public.notify_run_policy_retry() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.retry_after IS DISTINCT FROM OLD.retry_after THEN
        PERFORM pg_notify('athena_run_policy_work', '');
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER run_policy_retry_changed
    AFTER UPDATE OF retry_after ON public.run_policy_state
    FOR EACH ROW EXECUTE FUNCTION public.notify_run_policy_retry();

CREATE FUNCTION public.notify_gate_delivery_work() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.status = 'pending' AND
       (TG_OP = 'INSERT' OR
        (NEW.status, NEW.retry_after) IS DISTINCT FROM (OLD.status, OLD.retry_after)) THEN
        PERFORM pg_notify('athena_gate_delivery_work', '');
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER gate_delivery_work_changed
    AFTER INSERT OR UPDATE OF status, retry_after ON public.gate_run_action_deliveries
    FOR EACH ROW EXECUTE FUNCTION public.notify_gate_delivery_work();

-- Unified RBAC engine, scoped API/MCP credentials, and Agent authority.
CREATE TABLE public.lab_roles (
    id uuid PRIMARY KEY,
    lab_id uuid NOT NULL REFERENCES public.labs(id) ON DELETE CASCADE,
    name character varying(100) NOT NULL,
    description text,
    actions text[] NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT uq_lab_roles_lab_name UNIQUE (lab_id, name),
    CONSTRAINT ck_lab_roles_name_nonblank CHECK (char_length(btrim(name)) > 0)
);
CREATE INDEX ix_lab_roles_lab_id ON public.lab_roles (lab_id);

ALTER TABLE public.labs
    ADD COLUMN default_team_role character varying(50) DEFAULT 'editor',
    ADD COLUMN default_team_custom_role_id uuid REFERENCES public.lab_roles(id) ON DELETE RESTRICT,
    ADD CONSTRAINT ck_labs_default_team_role CHECK (
        (default_team_role IS NULL AND default_team_custom_role_id IS NULL)
        OR (default_team_role IN ('admin', 'editor', 'viewer') AND default_team_custom_role_id IS NULL)
        OR (default_team_role = 'custom' AND default_team_custom_role_id IS NOT NULL)
    );

ALTER TABLE public.lab_members
    DROP CONSTRAINT ck_lab_members_role,
    ADD COLUMN custom_role_id uuid REFERENCES public.lab_roles(id) ON DELETE RESTRICT,
    ADD CONSTRAINT ck_lab_members_role CHECK (
        (role IN ('admin', 'editor', 'viewer') AND custom_role_id IS NULL)
        OR (role = 'custom' AND custom_role_id IS NOT NULL)
    );

CREATE TABLE public.team_roles (
    id uuid PRIMARY KEY,
    team_id uuid NOT NULL REFERENCES public.teams(id) ON DELETE CASCADE,
    name character varying(100) NOT NULL,
    description text,
    actions text[] NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT uq_team_roles_team_name UNIQUE (team_id, name),
    CONSTRAINT ck_team_roles_name_nonblank CHECK (char_length(btrim(name)) > 0)
);
CREATE INDEX ix_team_roles_team_id ON public.team_roles (team_id);

ALTER TABLE public.team_members
    DROP CONSTRAINT ck_team_members_role,
    ADD COLUMN custom_role_id uuid REFERENCES public.team_roles(id) ON DELETE RESTRICT,
    ADD CONSTRAINT ck_team_members_role CHECK (
        (role IN ('admin', 'member') AND custom_role_id IS NULL)
        OR (role = 'custom' AND custom_role_id IS NOT NULL)
    );

CREATE TABLE public.api_credentials (
    id uuid PRIMARY KEY,
    kind character varying(32) NOT NULL,
    team_id uuid NOT NULL REFERENCES public.teams(id) ON DELETE CASCADE,
    lab_id uuid REFERENCES public.labs(id) ON DELETE CASCADE,
    name character varying(120) NOT NULL,
    token_prefix character varying(32) NOT NULL,
    token_hash character varying(64) NOT NULL UNIQUE,
    team_role character varying(50),
    team_custom_role_id uuid REFERENCES public.team_roles(id) ON DELETE RESTRICT,
    lab_role character varying(50),
    custom_role_id uuid REFERENCES public.lab_roles(id) ON DELETE RESTRICT,
    created_by_user_id uuid NOT NULL REFERENCES public.users(id) ON DELETE RESTRICT,
    expires_at timestamp with time zone,
    revoked_at timestamp with time zone,
    last_used_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_api_credentials_kind_scope CHECK (
        (kind = 'team_api_key' AND lab_id IS NULL AND lab_role IS NULL AND custom_role_id IS NULL AND (
            (team_role IN ('admin', 'member') AND team_custom_role_id IS NULL)
            OR (team_role = 'custom' AND team_custom_role_id IS NOT NULL)
        ))
        OR (kind IN ('lab_api_key', 'lab_mcp') AND lab_id IS NOT NULL AND team_role IS NULL AND team_custom_role_id IS NULL AND (
            (lab_role IN ('admin', 'editor', 'viewer') AND custom_role_id IS NULL)
            OR (lab_role = 'custom' AND custom_role_id IS NOT NULL)
        ))
    ),
    CONSTRAINT ck_api_credentials_name_nonblank CHECK (char_length(btrim(name)) > 0)
);
CREATE INDEX ix_api_credentials_team_id ON public.api_credentials (team_id);
CREATE INDEX ix_api_credentials_lab_id ON public.api_credentials (lab_id) WHERE lab_id IS NOT NULL;
CREATE INDEX ix_api_credentials_token_prefix ON public.api_credentials (token_prefix);

ALTER TABLE public.session_transcripts
    ADD COLUMN authority_kind character varying(32) DEFAULT 'owner' NOT NULL,
    ADD COLUMN authority_role character varying(50),
    ADD COLUMN authority_custom_role_id uuid REFERENCES public.lab_roles(id) ON DELETE RESTRICT,
    ADD COLUMN owner_credential_id uuid REFERENCES public.api_credentials(id) ON DELETE SET NULL,
    ADD CONSTRAINT ck_session_transcripts_authority CHECK (
        (authority_kind = 'owner' AND authority_role IS NULL AND authority_custom_role_id IS NULL)
        OR (authority_kind = 'lab_role' AND (
            (authority_role IN ('admin', 'editor', 'viewer') AND authority_custom_role_id IS NULL)
            OR (authority_role = 'custom' AND authority_custom_role_id IS NOT NULL)
        ))
    );

ALTER TABLE public.runs
    ADD COLUMN principal_credential_id uuid REFERENCES public.api_credentials(id) ON DELETE SET NULL,
    ADD COLUMN authority_kind character varying(32) DEFAULT 'owner' NOT NULL,
    ADD COLUMN authority_role character varying(50),
    ADD COLUMN authority_custom_role_id uuid REFERENCES public.lab_roles(id) ON DELETE RESTRICT,
    ADD CONSTRAINT ck_runs_authority CHECK (
        (authority_kind = 'owner' AND authority_role IS NULL AND authority_custom_role_id IS NULL)
        OR (authority_kind = 'lab_role' AND (
            (authority_role IN ('admin', 'editor', 'viewer') AND authority_custom_role_id IS NULL)
            OR (authority_role = 'custom' AND authority_custom_role_id IS NOT NULL)
        ))
    );

CREATE VIEW public.effective_lab_members AS
SELECT
    l.id AS lab_id,
    tm.user_id,
    CASE
        WHEN tm.role = 'admin' THEN 'admin'::character varying(50)
        WHEN lm.user_id IS NOT NULL THEN lm.role
        ELSE l.default_team_role
    END AS role,
    CASE
        WHEN tm.role = 'admin' THEN NULL::uuid
        WHEN lm.user_id IS NOT NULL THEN lm.custom_role_id
        ELSE l.default_team_custom_role_id
    END AS custom_role_id
FROM public.labs l
JOIN public.team_members tm ON tm.team_id = l.team_id
LEFT JOIN public.lab_members lm ON lm.lab_id = l.id AND lm.user_id = tm.user_id
WHERE tm.role = 'admin'
   OR lm.user_id IS NOT NULL
   OR l.default_team_role IS NOT NULL
UNION
SELECT
    lm.lab_id,
    lm.user_id,
    lm.role,
    lm.custom_role_id
FROM public.lab_members lm
WHERE NOT EXISTS (
    SELECT 1
    FROM public.labs l
    JOIN public.team_members tm ON tm.team_id = l.team_id AND tm.user_id = lm.user_id
    WHERE l.id = lm.lab_id
);

ALTER TABLE public.usage_ledger
    ADD COLUMN turn_source character varying(32) DEFAULT 'interactive' NOT NULL,
    ADD CONSTRAINT ck_usage_ledger_turn_source CHECK (
        (turn_source)::text = ANY (ARRAY['interactive'::text, 'gate_wake'::text, 'compaction'::text])
    );

CREATE INDEX ix_usage_ledger_team_source_created
    ON public.usage_ledger USING btree (team_id, turn_source, created_at);

CREATE TABLE public.execution_usage_ledger (
    execution_attempt_id uuid PRIMARY KEY,
    team_id uuid NOT NULL,
    lab_id uuid NOT NULL,
    run_id uuid NOT NULL,
    compute_pool_id uuid,
    compute_endpoint_id uuid,
    execution_backend character varying(64) NOT NULL,
    status character varying(50) NOT NULL,
    resolution character varying(20) NOT NULL,
    duration_ms bigint NOT NULL,
    cpu_millicores bigint DEFAULT 0 NOT NULL,
    memory_bytes bigint DEFAULT 0 NOT NULL,
    gpu_count integer DEFAULT 0 NOT NULL,
    started_at timestamp with time zone,
    completed_at timestamp with time zone NOT NULL,
    recorded_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_execution_usage_ledger_status CHECK (
        (status)::text = ANY (ARRAY['succeeded'::text, 'failed'::text, 'killed'::text, 'skipped'::text])
    ),
    CONSTRAINT ck_execution_usage_ledger_nonnegative CHECK (
        duration_ms >= 0
        AND cpu_millicores >= 0
        AND memory_bytes >= 0
        AND gpu_count >= 0
    )
);

CREATE INDEX ix_execution_usage_ledger_team_completed
    ON public.execution_usage_ledger USING btree (team_id, completed_at);

CREATE INDEX ix_execution_usage_ledger_completed
    ON public.execution_usage_ledger USING btree (completed_at);

CREATE FUNCTION public.record_execution_usage_on_terminal_attempt() RETURNS trigger
    LANGUAGE plpgsql AS $$
DECLARE
    v_lab_id uuid;
    v_team_id uuid;
    v_completed_at timestamp with time zone;
    v_duration_ms bigint;
    v_cpu_millicores bigint;
    v_memory_bytes bigint;
    v_gpu_count integer;
BEGIN
    IF NEW.status NOT IN ('succeeded', 'failed', 'killed', 'skipped') THEN
        RETURN NEW;
    END IF;
    IF TG_OP = 'UPDATE' AND OLD.status IS NOT DISTINCT FROM NEW.status THEN
        RETURN NEW;
    END IF;

    SELECT r.lab_id, l.team_id
      INTO v_lab_id, v_team_id
      FROM public.runs r
      JOIN public.labs l ON l.id = r.lab_id
     WHERE r.id = NEW.run_id;

    IF v_team_id IS NULL THEN
        RETURN NEW;
    END IF;

    v_completed_at := COALESCE(NEW.completed_at, now());
    v_duration_ms := CASE
        WHEN NEW.started_at IS NOT NULL THEN
            GREATEST(0, FLOOR(EXTRACT(EPOCH FROM (v_completed_at - NEW.started_at)) * 1000))::bigint
        ELSE 0
    END;
    v_cpu_millicores := GREATEST(0, COALESCE((NEW.resource_allocation ->> 'cpu_millicores')::bigint, 0));
    v_memory_bytes := GREATEST(0, COALESCE((NEW.resource_allocation ->> 'memory_bytes')::bigint, 0));
    v_gpu_count := GREATEST(0, COALESCE((NEW.resource_allocation ->> 'gpu')::integer, 0));

    INSERT INTO public.execution_usage_ledger (
        execution_attempt_id,
        team_id,
        lab_id,
        run_id,
        compute_pool_id,
        compute_endpoint_id,
        execution_backend,
        status,
        resolution,
        duration_ms,
        cpu_millicores,
        memory_bytes,
        gpu_count,
        started_at,
        completed_at
    ) VALUES (
        NEW.id,
        v_team_id,
        v_lab_id,
        NEW.run_id,
        NEW.compute_pool_id,
        NEW.compute_endpoint_id,
        NEW.execution_backend,
        NEW.status,
        NEW.resolution,
        v_duration_ms,
        v_cpu_millicores,
        v_memory_bytes,
        v_gpu_count,
        NEW.started_at,
        v_completed_at
    )
    ON CONFLICT (execution_attempt_id) DO NOTHING;

    RETURN NEW;
END;
$$;

CREATE TRIGGER execution_usage_on_terminal_attempt
    AFTER INSERT OR UPDATE OF status ON public.execution_attempts
    FOR EACH ROW
    EXECUTE FUNCTION public.record_execution_usage_on_terminal_attempt();

CREATE TABLE public.run_block_pause_requests (
    run_id uuid NOT NULL REFERENCES public.runs(id) ON DELETE CASCADE,
    execution_attempt_id uuid NOT NULL,
    request_id text NOT NULL CHECK (length(request_id) > 0),
    reason text NOT NULL,
    input_schema jsonb CHECK (jsonb_typeof(input_schema) = 'object'),
    resolution_payload jsonb CHECK (jsonb_typeof(resolution_payload) = 'object'),
    resolved_at timestamptz,
    PRIMARY KEY (execution_attempt_id, request_id),
    CHECK (resolution_payload IS NULL OR resolved_at IS NOT NULL)
);

CREATE UNIQUE INDEX run_block_pause_active_idx ON public.run_block_pause_requests(run_id)
    WHERE resolved_at IS NULL;

CREATE TABLE public.gate_firing_decisions (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    gate_firing_id uuid NOT NULL REFERENCES public.gate_firings(id) ON DELETE CASCADE,
    target_run_id uuid,
    node_ids text[] NOT NULL,
    input jsonb CHECK (jsonb_typeof(input) = 'object'),
    decided_at timestamptz NOT NULL
);

CREATE INDEX gate_firing_decisions_firing_idx ON public.gate_firing_decisions(gate_firing_id, id);

-- Every destination of a Run action has a delivery, including the source Run itself.
CREATE VIEW public.gate_firing_open_reviews AS
    SELECT d.gate_firing_id, d.run_id
    FROM public.gate_run_action_deliveries d
    JOIN public.gate_firing_actions a USING (gate_firing_id, action_index)
    LEFT JOIN public.runs r ON r.id = d.run_id
    WHERE a.action IN ('pause', 'hold') AND (
        d.status = 'pending' OR (d.status = 'succeeded' AND (
            r.pause_gate->>'gate_firing_id' = d.gate_firing_id::text OR
            EXISTS (SELECT FROM jsonb_each(CASE WHEN jsonb_typeof(r.held_nodes) = 'object'
                THEN r.held_nodes ELSE '{}'::jsonb END) AS held
                WHERE held.value->>'gate_firing_id' = d.gate_firing_id::text)
        ))
    );

CREATE VIEW public.run_review_state AS
    SELECT r.id AS run_id,
        CASE WHEN r.status = 'paused' THEN COALESCE(g.input_schema, b.input_schema) END AS pause_input_schema,
        CASE WHEN jsonb_typeof(r.held_nodes) = 'object' THEN (
            SELECT COALESCE(jsonb_object_agg(h.key, CASE WHEN hg.input_schema IS NULL THEN h.value
                ELSE h.value || jsonb_build_object('input_schema', hg.input_schema) END), '{}'::jsonb)
            FROM jsonb_each(r.held_nodes) h
            LEFT JOIN public.gates hg ON hg.id = (h.value->>'gate_id')::uuid
        ) ELSE r.held_nodes END AS held_nodes
    FROM public.runs r
    LEFT JOIN public.run_block_pause_requests b ON b.run_id = r.id AND b.resolved_at IS NULL
    LEFT JOIN public.gates g ON g.id = (r.pause_gate->>'gate_id')::uuid;

ALTER TABLE public.runs ADD COLUMN pause_review_id uuid;

CREATE FUNCTION public.notify_webhook_delivery_work() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('athena_webhook_delivery_work', '');
    RETURN NEW;
END;
$$;

CREATE TRIGGER webhook_delivery_work
AFTER INSERT OR UPDATE OF status ON public.gate_firing_actions
FOR EACH ROW WHEN (NEW.action = 'webhook' AND NEW.status = 'pending')
EXECUTE FUNCTION public.notify_webhook_delivery_work();

ALTER TABLE public.session_transcripts
    ADD COLUMN parent_agent_id uuid,
    ADD CONSTRAINT session_transcripts_parent_fk FOREIGN KEY (parent_agent_id)
        REFERENCES public.session_transcripts(id) ON DELETE NO ACTION DEFERRABLE INITIALLY DEFERRED,
    DROP CONSTRAINT ck_session_transcripts_hidden_controller,
    ADD CONSTRAINT ck_session_transcripts_visibility CHECK (
        CASE WHEN parent_agent_id IS NULL THEN visible OR controller_run_id IS NOT NULL
             ELSE NOT visible AND controller_run_id IS NULL AND parent_agent_id <> id END
    );

ALTER TABLE public.athena_sessions
    ADD COLUMN created_by_agent_id uuid REFERENCES public.session_transcripts(id) ON DELETE SET NULL;

CREATE INDEX ix_session_transcripts_parent ON public.session_transcripts(parent_agent_id)
    WHERE parent_agent_id IS NOT NULL;
CREATE INDEX ix_session_transcripts_open_children ON public.session_transcripts(parent_agent_id, id)
    WHERE parent_agent_id IS NOT NULL AND ended_at IS NULL;
CREATE INDEX ix_athena_sessions_created_by_agent ON public.athena_sessions(created_by_agent_id)
    WHERE created_by_agent_id IS NOT NULL;

-- A parent must predate its child. Immutable edges then preclude cycles, including
-- cycles constructed by inserting multiple rows in one deferred-FK transaction.
CREATE FUNCTION public.guard_agent_lineage() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        IF NEW.parent_agent_id IS DISTINCT FROM OLD.parent_agent_id
           OR NEW.session_id <> OLD.session_id
           OR (NEW.user_id <> OLD.user_id AND (OLD.parent_agent_id IS NOT NULL OR EXISTS (
               SELECT FROM public.session_transcripts child WHERE child.parent_agent_id = OLD.id
           ))) THEN
            RAISE EXCEPTION 'Agent lineage and ownership are immutable' USING ERRCODE = '23514';
        END IF;
    ELSIF NEW.parent_agent_id IS NOT NULL AND NOT EXISTS (
        SELECT 1 FROM public.session_transcripts parent
        JOIN public.athena_sessions source ON source.id = parent.session_id
        JOIN public.athena_sessions target ON target.id = NEW.session_id
        WHERE parent.id = NEW.parent_agent_id AND parent.user_id = NEW.user_id
          AND source.lab_id = target.lab_id AND parent.ended_at IS NULL
          AND source.archived_at IS NULL AND source.archive_operation_id IS NULL
          AND parent.lifecycle_generation = source.lifecycle_generation
          AND target.archived_at IS NULL AND target.archive_operation_id IS NULL
          AND NEW.lifecycle_generation = target.lifecycle_generation
    ) THEN
        RAISE EXCEPTION 'Invalid Agent parent' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER session_transcripts_lineage
BEFORE INSERT OR UPDATE OF parent_agent_id, session_id, user_id ON public.session_transcripts
FOR EACH ROW EXECUTE FUNCTION public.guard_agent_lineage();

-- Retain the authenticated source on the original directive even after archival.
ALTER TABLE public.session_directives
    ADD COLUMN submission_agent_id uuid,
    ADD COLUMN submission_session_id uuid,
    DROP CONSTRAINT ck_session_directives_submission_origin,
    ADD CONSTRAINT ck_session_directives_submission_origin CHECK (
        (submission_origin_kind IS NULL) = (effective_principal_user_id IS NULL)
        AND CASE COALESCE(submission_origin_kind, 'internal')
            WHEN 'internal' THEN submission_origin_kind IS NULL AND
                num_nonnulls(submission_agent_id, submission_session_id, submission_run_id,
                             submission_node_id, submission_execution_attempt_id) = 0
            WHEN 'human' THEN
                num_nonnulls(submission_agent_id, submission_session_id, submission_run_id,
                             submission_node_id, submission_execution_attempt_id) = 0
            WHEN 'action' THEN submission_agent_id IS NULL AND submission_session_id IS NULL
                AND submission_run_id IS NOT NULL AND submission_execution_attempt_id IS NOT NULL
                AND submission_node_id IS NOT NULL AND length(btrim(submission_node_id)) > 0
            WHEN 'managed_agent' THEN submission_agent_id IS NOT NULL
                AND submission_agent_id <> transcript_id AND submission_session_id IS NOT NULL
                AND submission_run_id IS NULL AND submission_execution_attempt_id IS NULL
                AND submission_node_id IS NULL
            ELSE false END
    );

-- A completion is a system event in the parent's existing queue. Receipt IDs
-- remain useful for audit after the originating Session has been removed.
ALTER TABLE public.session_directives ADD COLUMN completion_receipt_id uuid,
    ADD CONSTRAINT ck_session_directives_completion CHECK (
        completion_receipt_id IS NULL OR (kind = 'system_event' AND submission_origin_kind IS NULL)
    );
CREATE UNIQUE INDEX ix_session_directives_completion
    ON public.session_directives(transcript_id, completion_receipt_id)
    WHERE completion_receipt_id IS NOT NULL;
CREATE INDEX ix_session_directives_assignments
    ON public.session_directives(turn_owner_directive_id)
    WHERE submission_agent_id IS NOT NULL;

-- Derive activity from the same pending requests and directives used by the
-- driver. This view has no independent lifecycle or refresh process.
CREATE VIEW public.agent_activity AS
WITH lifecycle AS (
    SELECT t.id, t.session_id, t.parent_agent_id, t.ended_at, t.lifecycle_generation,
           COALESCE(NULLIF(t.title, ''), 'Agent ' || t.ordinal) AS display_name,
           t.pending_directive_count,
           CASE
               WHEN t.ended_at IS NOT NULL THEN 'closed'
               WHEN pending.kind = 'permission_request' THEN 'waiting_for_approval'
               WHEN pending.kind = 'session_question' THEN 'waiting_for_input'
               WHEN t.status = 'processing' OR EXISTS (
                   SELECT 1 FROM public.session_directives d
                   WHERE d.transcript_id = t.id AND d.status = 'processing'
               ) THEN 'running'
               WHEN t.pending_directive_count > 0 THEN 'queued'
               ELSE 'idle'
           END AS status
    FROM public.session_transcripts t
    LEFT JOIN LATERAL (
        SELECT r.kind FROM public.session_turns turn
        JOIN public.session_pending_requests r ON r.turn_id = turn.id
        WHERE turn.transcript_id = t.id AND r.state = 'pending'
          AND turn.phase IN ('waiting_approval', 'waiting_session_question')
        ORDER BY r.created_at, r.id LIMIT 1
    ) pending ON true
)
SELECT a.id, a.session_id, a.parent_agent_id, a.ended_at, a.display_name,
       a.pending_directive_count, a.status,
       CASE WHEN tools.names IS NOT NULL THEN 'tool'
            ELSE driver.provider_activity END AS activity,
       COALESCE(tools.names, ARRAY[]::text[]) AS active_tools
FROM lifecycle a
LEFT JOIN public.session_transcript_runtime_claims driver
    ON driver.transcript_id = a.id AND driver.lifecycle_generation = a.lifecycle_generation
    AND driver.lease_expires_at > statement_timestamp() AND a.status = 'running'
LEFT JOIN LATERAL (
    SELECT array_agg(call.tool_name::text ORDER BY turn.turn_index, call.tool_index) AS names
    FROM public.session_turns turn
    JOIN public.session_turn_calls call ON call.turn_id = turn.id
    WHERE turn.transcript_id = driver.transcript_id AND turn.completed_at IS NULL
      AND call.state = 'running'
) tools ON true;
