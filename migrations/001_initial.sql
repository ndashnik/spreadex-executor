-- Executor database. Fresh installations start with trading paused.

CREATE TABLE public.guard_execution_attempts (
    id bigint NOT NULL,
    client_order_id text NOT NULL,
    deal_id character varying(32) NOT NULL,
    grant_id character varying(32) NOT NULL,
    account_id character varying(32) NOT NULL,
    request jsonb NOT NULL,
    request_hash character varying(64) NOT NULL,
    state text NOT NULL,
    response jsonb,
    acknowledged_at timestamp with time zone,
    acknowledged_by bigint,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    journal_applied_at timestamp with time zone,
    reservation_price double precision,
    dispatch jsonb,
    position_version bigint,
    order_id character varying(32),
    CONSTRAINT guard_execution_attempts_check CHECK (((state = 'dispatching'::text) OR ((state = ANY (ARRAY['terminal'::text, 'unknown'::text, 'acknowledged'::text])) AND (response IS NOT NULL)))),
    CONSTRAINT guard_execution_attempts_check1 CHECK ((((state = 'acknowledged'::text) AND (acknowledged_at IS NOT NULL)) OR ((state <> 'acknowledged'::text) AND (acknowledged_at IS NULL) AND (acknowledged_by IS NULL)))),
    CONSTRAINT guard_execution_attempts_dispatch_object CHECK (((dispatch IS NULL) OR (jsonb_typeof(dispatch) = 'object'::text))),
    CONSTRAINT guard_execution_attempts_journal_applied_check CHECK (((journal_applied_at IS NULL) OR (state = 'acknowledged'::text) OR ((state = 'terminal'::text) AND (NOT COALESCE(((response ->> 'unknown'::text))::boolean, false))))),
    CONSTRAINT guard_execution_attempts_planned_price_check CHECK (((jsonb_typeof(request) = 'object'::text) AND (NOT (request ? 'limitPrice'::text)) AND (request ? 'plannedPrice'::text) AND (jsonb_typeof((request -> 'plannedPrice'::text)) = 'number'::text) AND (((request ->> 'plannedPrice'::text))::numeric > (0)::numeric))),
    CONSTRAINT guard_execution_attempts_request_hash_check CHECK (((request_hash)::text ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT guard_execution_attempts_reservation_price_check CHECK (((reservation_price IS NULL) OR ((reservation_price > (0)::double precision) AND (reservation_price < 'Infinity'::double precision)))),
    CONSTRAINT guard_execution_attempts_state_check CHECK ((state = ANY (ARRAY['dispatching'::text, 'terminal'::text, 'unknown'::text, 'acknowledged'::text])))
);

CREATE TABLE public.account_egress_checks (
    account_id character varying(32) NOT NULL,
    egress_id character varying(32) NOT NULL,
    credential_version_id character varying(32) NOT NULL,
    status text NOT NULL,
    error text,
    checked_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT account_egress_checks_error_check CHECK (((error IS NULL) OR (length(error) <= 120))),
    CONSTRAINT account_egress_checks_status_check CHECK ((status = ANY (ARRAY['ok'::text, 'failed'::text, 'unreachable'::text])))
);

CREATE TABLE public.egress (
    id character varying(32) NOT NULL,
    state text DEFAULT 'active'::text NOT NULL,
    exit_ip inet NOT NULL,
    proxy text,
    provider text NOT NULL,
    asn integer,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT egress_exit_ip_check CHECK ((family(exit_ip) = 4)),
    CONSTRAINT egress_provider_check CHECK (((length(provider) >= 1) AND (length(provider) <= 80))),
    CONSTRAINT egress_proxy_check CHECK (((((id)::text = 'direct'::text) AND (proxy IS NULL)) OR (((id)::text <> 'direct'::text) AND (proxy ~ '^http://[0-9]{1,3}(\.[0-9]{1,3}){3}:[0-9]{1,5}$'::text)))),
    CONSTRAINT egress_state_check CHECK ((state = ANY (ARRAY['active'::text, 'retiring'::text, 'retired'::text])))
);

CREATE TABLE public.exchange_credential_versions (
    id character varying(32) NOT NULL,
    account_id character varying(32) NOT NULL,
    key_id text,
    encrypted_payload jsonb,
    status text NOT NULL,
    verification_error text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    verified_at timestamp with time zone,
    retired_at timestamp with time zone,
    CONSTRAINT exchange_credential_versions_check CHECK ((((status = ANY (ARRAY['pending'::text, 'invalid'::text, 'deleted'::text])) AND (encrypted_payload IS NULL) AND (key_id IS NULL)) OR ((status <> ALL (ARRAY['pending'::text, 'deleted'::text])) AND (encrypted_payload IS NOT NULL) AND (key_id IS NOT NULL)))),
    CONSTRAINT exchange_credential_versions_status_check CHECK ((status = ANY (ARRAY['pending'::text, 'verifying'::text, 'active'::text, 'invalid'::text, 'superseded'::text, 'deleted'::text]))),
    CONSTRAINT exchange_credential_versions_verification_error_check CHECK (((verification_error IS NULL) OR (length(verification_error) <= 120)))
);

CREATE TABLE public.executor_owner (
    singleton boolean DEFAULT true NOT NULL,
    user_id bigint NOT NULL,
    telegram_chat_id bigint,
    pairing_hash character varying(64) NOT NULL,
    telegram_offset bigint DEFAULT 0 NOT NULL,
    engine_enabled boolean DEFAULT true NOT NULL,
    approval_limit_usd numeric,
    approval_max_leverage integer,
    language character varying(2) DEFAULT 'ru'::character varying NOT NULL,
    CONSTRAINT executor_owner_approval_limits CHECK ((((approval_limit_usd IS NULL) = (approval_max_leverage IS NULL)) AND ((approval_limit_usd IS NULL) OR (approval_limit_usd > (0)::numeric)) AND ((approval_max_leverage IS NULL) OR ((approval_max_leverage >= 1) AND (approval_max_leverage <= 50))))),
    CONSTRAINT executor_owner_language CHECK (language IN ('ru', 'en', 'es', 'ja', 'uk', 'hi')),
    CONSTRAINT executor_owner_singleton_check CHECK (singleton)
);

CREATE TABLE public.executor_users (
    user_id bigint NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT executor_users_user_id_check CHECK ((user_id > 0))
);

CREATE TABLE public.guard_entry_restrictions (
    credential_version_id character varying(32) NOT NULL,
    market text NOT NULL,
    symbol text NOT NULL,
    reason text NOT NULL,
    refused_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL
);

CREATE TABLE public.guard_position_journal (
    account_id character varying(32) NOT NULL,
    position_key text NOT NULL,
    version bigint DEFAULT 0 NOT NULL,
    confirmed numeric,
    confirmed_time_ms bigint,
    unpublished numeric DEFAULT 0 NOT NULL,
    unpublished_gross numeric DEFAULT 0 NOT NULL,
    unpublished_since timestamp with time zone,
    unpublished_time_ms bigint,
    published_version bigint DEFAULT 0 NOT NULL,
    CONSTRAINT guard_position_journal_unpublished_check CHECK (((unpublished_gross >= abs(unpublished)) AND ((unpublished_gross = (0)::numeric) = (unpublished_since IS NULL)))),
    CONSTRAINT guard_position_journal_version_check CHECK ((version >= 0)),
    CONSTRAINT guard_position_published_version_check CHECK (((published_version >= 0) AND (published_version <= version)))
);

CREATE TABLE public.guard_runtime_state (
    singleton boolean DEFAULT true NOT NULL,
    halted boolean DEFAULT true NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT guard_runtime_state_singleton_check CHECK (singleton)
);

CREATE TABLE public.guard_security_events (
    id bigint NOT NULL,
    user_id bigint,
    event_type text NOT NULL,
    resource_type text NOT NULL,
    resource_id text,
    details jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    notification_due_at timestamp with time zone,
    CONSTRAINT guard_security_events_event_type_check CHECK ((event_type ~ '^[a-z0-9_.-]+$'::text)),
    CONSTRAINT guard_security_events_resource_type_check CHECK ((resource_type ~ '^[a-z0-9_.-]+$'::text))
);

CREATE TABLE public.live_execution_grants (
    id character varying(32) NOT NULL,
    deal_id character varying(32) NOT NULL,
    version integer NOT NULL,
    user_id bigint NOT NULL,
    buy_account_id character varying(32) NOT NULL,
    sell_account_id character varying(32) NOT NULL,
    buy_leg jsonb NOT NULL,
    sell_leg jsonb NOT NULL,
    anchor jsonb NOT NULL,
    open_params jsonb,
    status text NOT NULL,
    start_before timestamp with time zone NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    claimed_at timestamp with time zone,
    committed_at timestamp with time zone,
    ended_at timestamp with time zone,
    position_snapshot jsonb,
    open_target jsonb,
    open_sealed_at timestamp with time zone,
    position_ledger jsonb,
    entry_prices jsonb,
    owner_approved_at timestamp with time zone,
    replayable boolean DEFAULT true NOT NULL,
    CONSTRAINT live_execution_grants_activated_ledger_check CHECK (((committed_at IS NULL) OR (position_ledger IS NOT NULL))),
    CONSTRAINT live_execution_grants_check CHECK ((((status = 'pending'::text) AND (claimed_at IS NULL) AND (committed_at IS NULL) AND (ended_at IS NULL)) OR ((status = 'claimed'::text) AND (claimed_at IS NOT NULL) AND (committed_at IS NULL) AND (ended_at IS NULL)) OR ((status = 'active'::text) AND (claimed_at IS NOT NULL) AND (committed_at IS NOT NULL) AND (ended_at IS NULL)) OR ((status = ANY (ARRAY['superseded'::text, 'closed'::text])) AND (claimed_at IS NOT NULL) AND (committed_at IS NOT NULL) AND (ended_at IS NOT NULL)) OR ((status = 'revoked'::text) AND (ended_at IS NOT NULL)) OR ((status = 'expired'::text) AND (committed_at IS NULL) AND (ended_at IS NOT NULL)))),
    CONSTRAINT live_execution_grants_entry_prices_check CHECK (((entry_prices IS NULL) OR ((version = 1) AND ((open_params IS NULL) OR (committed_at IS NOT NULL)) AND
CASE
    WHEN ((jsonb_typeof(entry_prices) = 'object'::text) AND (jsonb_typeof((entry_prices -> 'buy'::text)) = 'number'::text) AND (jsonb_typeof((entry_prices -> 'sell'::text)) = 'number'::text)) THEN ((((entry_prices ->> 'buy'::text))::numeric > (0)::numeric) AND (((entry_prices ->> 'sell'::text))::numeric > (0)::numeric) AND (((entry_prices - 'buy'::text) - 'sell'::text) = '{}'::jsonb))
    ELSE false
END))),
    CONSTRAINT live_execution_grants_open_target_check CHECK (((open_target IS NULL) OR (((open_params IS NOT NULL) AND (jsonb_typeof(open_target) = 'object'::text) AND (jsonb_typeof((open_target -> 'buyQty'::text)) = 'number'::text) AND (jsonb_typeof((open_target -> 'sellQty'::text)) = 'number'::text) AND (((open_target ->> 'buyQty'::text))::double precision >= (0)::double precision) AND (((open_target ->> 'sellQty'::text))::double precision >= (0)::double precision) AND (((open_target ->> 'buyQty'::text))::double precision < 'Infinity'::double precision) AND (((open_target ->> 'sellQty'::text))::double precision < 'Infinity'::double precision)) IS TRUE))),
    CONSTRAINT live_execution_grants_position_snapshot_check CHECK (((position_snapshot IS NULL) OR (jsonb_typeof(position_snapshot) = 'object'::text))),
    CONSTRAINT live_execution_grants_status_check CHECK ((status = ANY (ARRAY['pending'::text, 'claimed'::text, 'active'::text, 'superseded'::text, 'revoked'::text, 'closed'::text, 'expired'::text]))),
    CONSTRAINT live_execution_grants_version_check CHECK ((version > 0))
);

CREATE TABLE public.live_order_authorizations (
    id character varying(32) NOT NULL,
    order_id character varying(32) NOT NULL,
    root_grant_id character varying(32) NOT NULL,
    deal_id character varying(32) NOT NULL,
    user_id bigint NOT NULL,
    open_params jsonb NOT NULL,
    open_target jsonb NOT NULL,
    allowance_base jsonb DEFAULT '{"buyQty": 0, "sellQty": 0}'::jsonb NOT NULL,
    status text NOT NULL,
    start_before timestamp with time zone NOT NULL,
    claimed_at timestamp with time zone,
    committed_at timestamp with time zone,
    sealed_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    owner_approved_at timestamp with time zone,
    open_filled_buy_qty numeric DEFAULT 0 NOT NULL,
    open_filled_sell_qty numeric DEFAULT 0 NOT NULL,
    open_filled_buy_usd numeric DEFAULT 0 NOT NULL,
    open_filled_sell_usd numeric DEFAULT 0 NOT NULL,
    previous_authorization_id character varying(32),
    open_rollback_buy_qty numeric DEFAULT 0 NOT NULL,
    open_rollback_sell_qty numeric DEFAULT 0 NOT NULL,
    open_rollback_buy_usd numeric DEFAULT 0 NOT NULL,
    open_rollback_sell_usd numeric DEFAULT 0 NOT NULL,
    replayable boolean DEFAULT true NOT NULL,
    inherited_trigger_pct double precision,
    is_policy_edit boolean DEFAULT false NOT NULL,
    CONSTRAINT live_order_authorizations_allowance_base_check CHECK ((jsonb_typeof(allowance_base) = 'object'::text)),
    CONSTRAINT live_order_authorizations_check CHECK (((inherited_trigger_pct > ('-200'::integer)::double precision) AND (inherited_trigger_pct <= ((open_params ->> 'triggerSpreadPct'::text))::double precision))),
    CONSTRAINT live_order_authorizations_open_filled_check CHECK (((open_filled_buy_qty >= (0)::numeric) AND (open_filled_buy_qty < 'Infinity'::numeric) AND (open_filled_sell_qty >= (0)::numeric) AND (open_filled_sell_qty < 'Infinity'::numeric) AND (((id)::text = (order_id)::text) OR ((open_filled_buy_qty = (0)::numeric) AND (open_filled_sell_qty = (0)::numeric))))),
    CONSTRAINT live_order_authorizations_open_params_check CHECK ((jsonb_typeof(open_params) = 'object'::text)),
    CONSTRAINT live_order_authorizations_open_target_check CHECK ((jsonb_typeof(open_target) = 'object'::text)),
    CONSTRAINT live_order_authorizations_open_usd_check CHECK (((open_filled_buy_usd >= (0)::numeric) AND (open_filled_buy_usd < 'Infinity'::numeric) AND (open_filled_sell_usd >= (0)::numeric) AND (open_filled_sell_usd < 'Infinity'::numeric) AND (((id)::text = (order_id)::text) OR ((open_filled_buy_usd = (0)::numeric) AND (open_filled_sell_usd = (0)::numeric))))),
    CONSTRAINT live_order_authorizations_status_check CHECK ((status = ANY (ARRAY['pending'::text, 'claimed'::text, 'active'::text, 'sealed'::text, 'revoked'::text, 'expired'::text])))
);

CREATE TABLE public.user_egress (
    user_id bigint NOT NULL,
    current_id character varying(32),
    switched_at timestamp with time zone DEFAULT now() NOT NULL,
    switch_reason text DEFAULT 'assigned'::text NOT NULL,
    requested text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    egress1_id character varying(32) NOT NULL,
    egress2_id character varying(32),
    egress3_id character varying(32),
    CONSTRAINT user_egress_current_member CHECK (((current_id IS NULL) OR (((current_id)::text = (egress1_id)::text) OR ((current_id)::text = (egress2_id)::text) OR ((current_id)::text = (egress3_id)::text)))),
    CONSTRAINT user_egress_distinct_ips CHECK ((((egress1_id)::text <> (egress2_id)::text) AND ((egress1_id)::text <> (egress3_id)::text) AND ((egress2_id)::text <> (egress3_id)::text))),
    CONSTRAINT user_egress_requested_member CHECK (((requested IS NULL) OR ((requested = (egress1_id)::text) OR (requested = (egress2_id)::text) OR (requested = (egress3_id)::text)))),
    CONSTRAINT user_egress_route_shape CHECK (((((egress1_id)::text = 'direct'::text) AND (egress2_id IS NULL) AND (egress3_id IS NULL) AND ((current_id)::text = 'direct'::text)) OR (((egress1_id)::text <> 'direct'::text) AND (egress2_id IS NOT NULL) AND (egress3_id IS NOT NULL)))),
    CONSTRAINT user_egress_switch_reason_check CHECK ((length(switch_reason) <= 40))
);

CREATE TABLE public.user_exchange_accounts (
    id character varying(32) NOT NULL,
    user_id bigint NOT NULL,
    exchange text NOT NULL,
    label text NOT NULL,
    state text NOT NULL,
    remote_account_id text,
    verification jsonb DEFAULT '{}'::jsonb NOT NULL,
    disconnect_requested boolean DEFAULT false NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    disconnected_at timestamp with time zone,
    attention_reason text,
    CONSTRAINT user_exchange_accounts_attention_reason_check CHECK (((attention_reason IS NULL) OR (length(btrim(attention_reason)) > 0))),
    CONSTRAINT user_exchange_accounts_check CHECK (((state = 'disconnected'::text) = (disconnected_at IS NOT NULL))),
    CONSTRAINT user_exchange_accounts_exchange_check CHECK (((exchange = lower(exchange)) AND (exchange ~ '^[a-z0-9_-]+$'::text))),
    CONSTRAINT user_exchange_accounts_label_check CHECK ((length(label) <= 80)),
    CONSTRAINT user_exchange_accounts_label_present CHECK ((length(btrim(label)) > 0)),
    CONSTRAINT user_exchange_accounts_state_check CHECK ((state = ANY (ARRAY['pending'::text, 'active'::text, 'closing_only'::text, 'needs_attention'::text, 'disconnected'::text])))
);

COMMENT ON COLUMN public.guard_execution_attempts.journal_applied_at IS 'Trading durably applied this known terminal result or adopted a manually reviewed outcome';

COMMENT ON COLUMN public.live_order_authorizations.open_filled_buy_qty IS 'Gross OPEN fills, before base fees, across all confirmations of this order; owned only by id=order_id';

COMMENT ON COLUMN public.live_order_authorizations.open_filled_sell_qty IS 'Gross OPEN fills across all confirmations of this order; closing never refills its allowance';

CREATE SEQUENCE public.guard_execution_attempts_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

CREATE SEQUENCE public.guard_security_events_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE public.guard_execution_attempts_id_seq OWNED BY public.guard_execution_attempts.id;

ALTER SEQUENCE public.guard_security_events_id_seq OWNED BY public.guard_security_events.id;

ALTER TABLE ONLY public.guard_execution_attempts ALTER COLUMN id SET DEFAULT nextval('public.guard_execution_attempts_id_seq'::regclass);

ALTER TABLE ONLY public.guard_security_events ALTER COLUMN id SET DEFAULT nextval('public.guard_security_events_id_seq'::regclass);

ALTER TABLE ONLY public.account_egress_checks
    ADD CONSTRAINT account_egress_checks_pkey PRIMARY KEY (account_id, egress_id);

ALTER TABLE ONLY public.egress
    ADD CONSTRAINT egress_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.exchange_credential_versions
    ADD CONSTRAINT exchange_credential_versions_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.executor_owner
    ADD CONSTRAINT executor_owner_pkey PRIMARY KEY (singleton);

ALTER TABLE ONLY public.executor_users
    ADD CONSTRAINT executor_users_pkey PRIMARY KEY (user_id);

ALTER TABLE ONLY public.guard_entry_restrictions
    ADD CONSTRAINT guard_entry_restrictions_pkey PRIMARY KEY (credential_version_id, market, symbol);

ALTER TABLE ONLY public.guard_execution_attempts
    ADD CONSTRAINT guard_execution_attempts_client_order_id_key UNIQUE (client_order_id);

ALTER TABLE ONLY public.guard_execution_attempts
    ADD CONSTRAINT guard_execution_attempts_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.guard_position_journal
    ADD CONSTRAINT guard_position_journal_pkey PRIMARY KEY (account_id, position_key);

ALTER TABLE ONLY public.guard_runtime_state
    ADD CONSTRAINT guard_runtime_state_pkey PRIMARY KEY (singleton);

ALTER TABLE ONLY public.guard_security_events
    ADD CONSTRAINT guard_security_events_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.live_execution_grants
    ADD CONSTRAINT live_execution_grants_deal_id_version_key UNIQUE (deal_id, version);

ALTER TABLE ONLY public.live_execution_grants
    ADD CONSTRAINT live_execution_grants_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.live_order_authorizations
    ADD CONSTRAINT live_order_authorizations_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.user_egress
    ADD CONSTRAINT user_egress_pkey PRIMARY KEY (user_id);

ALTER TABLE ONLY public.user_exchange_accounts
    ADD CONSTRAINT user_exchange_accounts_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.account_egress_checks
    ADD CONSTRAINT account_egress_checks_account_id_fkey FOREIGN KEY (account_id) REFERENCES public.user_exchange_accounts(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.account_egress_checks
    ADD CONSTRAINT account_egress_checks_egress_id_fkey FOREIGN KEY (egress_id) REFERENCES public.egress(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.exchange_credential_versions
    ADD CONSTRAINT exchange_credential_versions_account_id_fkey FOREIGN KEY (account_id) REFERENCES public.user_exchange_accounts(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.executor_owner
    ADD CONSTRAINT executor_owner_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.executor_users(user_id);

ALTER TABLE ONLY public.guard_entry_restrictions
    ADD CONSTRAINT guard_entry_restrictions_credential_version_id_fkey FOREIGN KEY (credential_version_id) REFERENCES public.exchange_credential_versions(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.guard_execution_attempts
    ADD CONSTRAINT guard_execution_attempts_account_id_fkey FOREIGN KEY (account_id) REFERENCES public.user_exchange_accounts(id);

ALTER TABLE ONLY public.guard_execution_attempts
    ADD CONSTRAINT guard_execution_attempts_acknowledged_by_fkey FOREIGN KEY (acknowledged_by) REFERENCES public.executor_users(user_id) ON DELETE SET NULL;

ALTER TABLE ONLY public.guard_execution_attempts
    ADD CONSTRAINT guard_execution_attempts_grant_id_fkey FOREIGN KEY (grant_id) REFERENCES public.live_execution_grants(id);

ALTER TABLE ONLY public.guard_position_journal
    ADD CONSTRAINT guard_position_journal_account_id_fkey FOREIGN KEY (account_id) REFERENCES public.user_exchange_accounts(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.guard_security_events
    ADD CONSTRAINT guard_security_events_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.executor_users(user_id) ON DELETE SET NULL;

ALTER TABLE ONLY public.live_execution_grants
    ADD CONSTRAINT live_execution_grants_buy_account_id_fkey FOREIGN KEY (buy_account_id) REFERENCES public.user_exchange_accounts(id);

ALTER TABLE ONLY public.live_execution_grants
    ADD CONSTRAINT live_execution_grants_sell_account_id_fkey FOREIGN KEY (sell_account_id) REFERENCES public.user_exchange_accounts(id);

ALTER TABLE ONLY public.live_execution_grants
    ADD CONSTRAINT live_execution_grants_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.executor_users(user_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.live_order_authorizations
    ADD CONSTRAINT live_order_authorizations_original_order_fkey FOREIGN KEY (order_id) REFERENCES public.live_order_authorizations(id) DEFERRABLE INITIALLY DEFERRED;

ALTER TABLE ONLY public.live_order_authorizations
    ADD CONSTRAINT live_order_authorizations_previous_authorization_id_fkey FOREIGN KEY (previous_authorization_id) REFERENCES public.live_order_authorizations(id);

ALTER TABLE ONLY public.live_order_authorizations
    ADD CONSTRAINT live_order_authorizations_root_grant_id_fkey FOREIGN KEY (root_grant_id) REFERENCES public.live_execution_grants(id);

ALTER TABLE ONLY public.live_order_authorizations
    ADD CONSTRAINT live_order_authorizations_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.executor_users(user_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.user_egress
    ADD CONSTRAINT user_egress_current_id_fkey FOREIGN KEY (current_id) REFERENCES public.egress(id);

ALTER TABLE ONLY public.user_egress
    ADD CONSTRAINT user_egress_egress1_id_fkey FOREIGN KEY (egress1_id) REFERENCES public.egress(id);

ALTER TABLE ONLY public.user_egress
    ADD CONSTRAINT user_egress_egress2_id_fkey FOREIGN KEY (egress2_id) REFERENCES public.egress(id);

ALTER TABLE ONLY public.user_egress
    ADD CONSTRAINT user_egress_egress3_id_fkey FOREIGN KEY (egress3_id) REFERENCES public.egress(id);

ALTER TABLE ONLY public.user_egress
    ADD CONSTRAINT user_egress_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.executor_users(user_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.user_exchange_accounts
    ADD CONSTRAINT user_exchange_accounts_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.executor_users(user_id) ON DELETE CASCADE;

CREATE UNIQUE INDEX egress_exit_ip_uq ON public.egress USING btree (exit_ip) WHERE (state <> 'retired'::text);

CREATE UNIQUE INDEX egress_proxy_uq ON public.egress USING btree (proxy) WHERE (state <> 'retired'::text);

CREATE INDEX exchange_credential_versions_account_idx ON public.exchange_credential_versions USING btree (account_id, created_at DESC);

CREATE UNIQUE INDEX exchange_credential_versions_active_uq ON public.exchange_credential_versions USING btree (account_id) WHERE (status = 'active'::text);

CREATE INDEX guard_execution_attempts_deal_idx ON public.guard_execution_attempts USING btree (deal_id, created_at);

CREATE INDEX guard_execution_attempts_dex_order_idx ON public.guard_execution_attempts USING btree (account_id, ((response ->> 'exchangeOrderId'::text))) WHERE ((((request -> 'leg'::text) ->> 'market'::text) = 'dex'::text) AND ((response ->> 'exchangeOrderId'::text) IS NOT NULL));

CREATE INDEX guard_execution_attempts_fire_sequence_idx ON public.guard_execution_attempts USING btree (deal_id, (((request #>> '{metrics,group}'::text[]))::numeric) DESC);

CREATE INDEX guard_execution_attempts_metrics_scope_idx ON public.guard_execution_attempts USING btree (deal_id, ((request #> '{metrics,scope}'::text[])), id) WHERE (request ? 'metrics'::text);

CREATE INDEX guard_execution_attempts_order_idx ON public.guard_execution_attempts USING btree (deal_id, order_id, id);

CREATE INDEX guard_execution_attempts_pending_deal_idx ON public.guard_execution_attempts USING btree (deal_id, grant_id) WHERE (state = ANY (ARRAY['dispatching'::text, 'unknown'::text]));

CREATE INDEX guard_execution_attempts_position_idx ON public.guard_execution_attempts USING btree (account_id, (((((request -> 'leg'::text) ->> 'market'::text) || ':'::text) ||
CASE
    WHEN (((request -> 'leg'::text) ->> 'market'::text) = 'spot'::text) THEN upper(((request -> 'leg'::text) ->> 'baseAsset'::text))
    ELSE ((request -> 'leg'::text) ->> 'rawSymbol'::text)
END)));

CREATE INDEX guard_execution_attempts_publication_idx ON public.guard_execution_attempts USING btree (account_id, (((((request -> 'leg'::text) ->> 'market'::text) || ':'::text) ||
CASE
    WHEN (((request -> 'leg'::text) ->> 'market'::text) = 'spot'::text) THEN upper(((request -> 'leg'::text) ->> 'baseAsset'::text))
    ELSE ((request -> 'leg'::text) ->> 'rawSymbol'::text)
END)), position_version) WHERE ((state = ANY (ARRAY['terminal'::text, 'acknowledged'::text])) AND (position_version IS NOT NULL));

CREATE INDEX guard_execution_attempts_recovery_idx ON public.guard_execution_attempts USING btree (account_id, state, journal_applied_at, created_at) WHERE (state = ANY (ARRAY['prepared'::text, 'dispatching'::text, 'unknown'::text, 'terminal'::text]));

CREATE INDEX guard_execution_attempts_unapplied_deal_idx ON public.guard_execution_attempts USING btree (deal_id, id) WHERE (journal_applied_at IS NULL);

CREATE UNIQUE INDEX guard_execution_attempts_venue_key_inflight ON public.guard_execution_attempts USING btree (((request #>> '{leg,exchange}'::text[])), ((dispatch ->> 'accountIndex'::text)), ((dispatch ->> 'apiKeyIndex'::text))) WHERE ((state = ANY (ARRAY['dispatching'::text, 'unknown'::text])) AND (dispatch ?& ARRAY['accountIndex'::text, 'apiKeyIndex'::text]));

CREATE INDEX guard_execution_terminal_history_idx ON public.guard_execution_attempts USING btree (deal_id, id) WHERE (state = ANY (ARRAY['terminal'::text, 'acknowledged'::text]));

CREATE INDEX guard_execution_unproven_open_idx ON public.guard_execution_attempts USING btree (deal_id, order_id) WHERE (((request ->> 'phase'::text) = 'open'::text) AND (state = 'acknowledged'::text) AND ((response -> 'unknown'::text) = 'true'::jsonb));

CREATE INDEX guard_security_events_notification_due_idx ON public.guard_security_events USING btree (notification_due_at, id) WHERE ((notification_due_at IS NOT NULL) AND (user_id IS NOT NULL));

CREATE INDEX guard_security_events_resource_idx ON public.guard_security_events USING btree (resource_type, resource_id, created_at DESC);

CREATE INDEX guard_security_events_type_idx ON public.guard_security_events USING btree (event_type, id DESC);

CREATE UNIQUE INDEX live_execution_grants_active_uq ON public.live_execution_grants USING btree (deal_id) WHERE (status = 'active'::text);

CREATE INDEX live_execution_grants_expiry_idx ON public.live_execution_grants USING btree (start_before) WHERE ((status = ANY (ARRAY['pending'::text, 'claimed'::text])) AND (committed_at IS NULL));

CREATE INDEX live_execution_grants_owner_idx ON public.live_execution_grants USING btree (user_id, created_at DESC);

CREATE UNIQUE INDEX live_execution_grants_uncommitted_uq ON public.live_execution_grants USING btree (deal_id) WHERE (status = ANY (ARRAY['pending'::text, 'claimed'::text]));

CREATE UNIQUE INDEX live_order_authorizations_active_order_idx ON public.live_order_authorizations USING btree (deal_id, order_id) WHERE (status = 'active'::text);

CREATE INDEX live_order_authorizations_deal_idx ON public.live_order_authorizations USING btree (deal_id, id);

CREATE INDEX live_order_authorizations_order_idx ON public.live_order_authorizations USING btree (deal_id, order_id, id);

CREATE INDEX live_order_authorizations_pending_idx ON public.live_order_authorizations USING btree (root_grant_id, start_before, id) WHERE (status = ANY (ARRAY['pending'::text, 'claimed'::text]));

CREATE INDEX user_egress_current_idx ON public.user_egress USING btree (current_id);

CREATE INDEX user_egress_first_idx ON public.user_egress USING btree (egress1_id);

CREATE INDEX user_egress_second_idx ON public.user_egress USING btree (egress2_id);

CREATE INDEX user_egress_third_idx ON public.user_egress USING btree (egress3_id);

CREATE UNIQUE INDEX user_exchange_accounts_label_uq ON public.user_exchange_accounts USING btree (user_id, lower(btrim(label))) WHERE (state <> 'disconnected'::text);

CREATE INDEX user_exchange_accounts_owner_idx ON public.user_exchange_accounts USING btree (user_id, exchange, created_at DESC);

CREATE UNIQUE INDEX user_exchange_accounts_remote_uq ON public.user_exchange_accounts USING btree (user_id, exchange, remote_account_id) WHERE ((remote_account_id IS NOT NULL) AND (state <> 'disconnected'::text));

CREATE FUNCTION public.guard_can_reuse_verification(
    p_issue text,
    p_verified_at timestamp with time zone,
    p_switched_at timestamp with time zone,
    p_withdrawal_disabled boolean,
    p_max_age_sec double precision,
    p_checked_at timestamp with time zone) RETURNS boolean
    LANGUAGE sql IMMUTABLE
    AS $$
  SELECT coalesce(
    (p_issue IS NULL OR p_issue IN ('service_unavailable', 'rate_limited'))
    AND p_withdrawal_disabled AND p_max_age_sec > 0
    AND p_verified_at BETWEEN p_checked_at - make_interval(secs => p_max_age_sec) AND p_checked_at
    AND (p_switched_at IS NULL OR p_verified_at >= p_switched_at),
    false
  );
$$;

CREATE FUNCTION public.guard_claim_attempts(
    p_grant_id character varying,
    p_deal_id character varying,
    p_user_id bigint,
    p_authorization_id character varying,
    p_order_id character varying,
    p_opening boolean,
    p_wanted jsonb,
    p_fingerprint text,
    p_claims jsonb) RETURNS SETOF public.guard_execution_attempts
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
    AS $$
#variable_conflict use_column
BEGIN
  PERFORM 1 FROM live_execution_grants g WHERE g.id = p_grant_id FOR SHARE;
  -- p_wanted is sorted by (account, position), like every position writer.
  INSERT INTO guard_position_journal AS j (account_id, position_key, version)
  SELECT wanted.item ->> 'account_id', wanted.item ->> 'position_key', 1
  FROM jsonb_array_elements(p_wanted) WITH ORDINALITY AS wanted(item, ordinal)
  ORDER BY wanted.ordinal
  ON CONFLICT (account_id, position_key) DO UPDATE SET version = j.version + 1;
  IF (SELECT f.fingerprint FROM guard_admission_facts(
        p_grant_id, p_deal_id, p_user_id, p_authorization_id, p_order_id, p_opening, p_wanted) f LIMIT 1)
     IS DISTINCT FROM p_fingerprint THEN
    RAISE EXCEPTION 'admission facts changed' USING ERRCODE = 'serialization_failure';
  END IF;
  RETURN QUERY
    INSERT INTO guard_execution_attempts
      (client_order_id, deal_id, grant_id, account_id, request, request_hash, state, reservation_price, order_id)
    SELECT claim.client_order_id, p_deal_id, p_grant_id, claim.account_id, claim.request, claim.request_hash,
           'dispatching', claim.reservation_price, p_order_id
    FROM jsonb_to_recordset(p_claims) AS claim(
      client_order_id text, account_id varchar, request jsonb, request_hash varchar, reservation_price double precision)
    ORDER BY claim.client_order_id
    RETURNING *;
END $$;

CREATE FUNCTION public.guard_open_filled_qty(request jsonb, response jsonb, state text) RETURNS numeric
    LANGUAGE plpgsql IMMUTABLE
    AS $$
DECLARE requested numeric; filled numeric; average numeric;
BEGIN
  response := coalesce(response, '{}');
  requested := (request->>'qty')::numeric;
  filled := coalesce(nullif(response->>'filledQty', ''), '0')::numeric;
  average := (response->>'avgPrice')::numeric;
  IF NOT coalesce(
    jsonb_typeof(request) = 'object' AND jsonb_typeof(response) = 'object'
    AND state IN ('dispatching', 'terminal', 'unknown', 'acknowledged')
    AND jsonb_typeof(request->'qty') IN ('number', 'string')
    AND requested > 0 AND requested < 'Infinity'::numeric
    AND jsonb_typeof(request->'plannedPrice') IN ('number', 'string')
    AND (request->>'plannedPrice')::numeric > 0
    AND (request->>'plannedPrice')::numeric < 'Infinity'::numeric
    AND (state = 'dispatching' OR (
      coalesce(jsonb_typeof(response->'filledQty'), 'null') IN ('number', 'string', 'null')
      AND filled >= 0 AND filled < 'Infinity'::numeric
      AND (NOT response ? 'allowsOverfill' OR jsonb_typeof(response->'allowsOverfill') = 'boolean')
      AND (filled <= requested * (1 + 1e-9) + 1e-12 OR response->'allowsOverfill' = 'true'::jsonb)
      AND coalesce(jsonb_typeof(response->'avgPrice'), 'null') IN ('number', 'string', 'null')
      -- Manual ACK preserves uncertain quantity evidence, not a proven price.
      -- The following native snapshot supplies inventory/cost independently.
      AND (filled = 0 OR state = 'unknown'
        OR (state = 'acknowledged' AND response->'unknown' = 'true'::jsonb)
        OR (average > 0 AND average < 'Infinity'::numeric))
    )), false
  ) THEN
    RAISE EXCEPTION 'invalid OPEN execution evidence' USING ERRCODE = '23514';
  END IF;
  -- During reconciliation the full requested quantity is reserved instead.
  RETURN CASE WHEN state = 'dispatching' THEN 0 ELSE filled END;
END $$;

CREATE FUNCTION public.guard_open_filled_usd(response jsonb, filled numeric) RETURNS numeric
    LANGUAGE sql IMMUTABLE
    AS $$
  SELECT CASE WHEN filled > 0 AND average > 0 AND average < 'Infinity'::numeric
              THEN filled * average ELSE 0 END
  FROM (SELECT (response->>'avgPrice')::numeric AS average) price;
$$;

CREATE FUNCTION public.guard_open_rollback(request jsonb, response jsonb, state text) RETURNS numeric[]
    LANGUAGE sql IMMUTABLE
    AS $$
  SELECT CASE WHEN state IN ('terminal', 'acknowledged')
                 AND request->>'phase' = 'close'
                 AND request#>'{metrics,rollback}' = 'true'::jsonb
                 AND response->'unknown' = 'false'::jsonb
                 AND jsonb_typeof(response->'rollbackCredit') = 'object'
              THEN ARRAY[(response#>>'{rollbackCredit,qty}')::numeric,
                         (response#>>'{rollbackCredit,cost}')::numeric]
              ELSE ARRAY[0::numeric, 0::numeric] END;
$$;

CREATE FUNCTION public.guard_update_open_rollback() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE previous numeric[] := ARRAY[0::numeric,0::numeric];
        current numeric[] := ARRAY[0::numeric,0::numeric];
        item record;
BEGIN
  IF TG_OP<>'INSERT' AND OLD.order_id IS NOT NULL THEN
    previous := guard_open_rollback(OLD.request,OLD.response,OLD.state);
  END IF;
  IF TG_OP<>'DELETE' AND NEW.order_id IS NOT NULL THEN
    current := guard_open_rollback(NEW.request,NEW.response,NEW.state);
  END IF;
  FOR item IN
    SELECT deal_id,order_id,role,sum(qty) AS qty,sum(usd) AS usd FROM (
      SELECT OLD.deal_id,OLD.order_id,OLD.request->>'legRole' AS role,-previous[1] AS qty,-previous[2] AS usd
      WHERE TG_OP<>'INSERT'
      UNION ALL
      SELECT NEW.deal_id,NEW.order_id,NEW.request->>'legRole',current[1],current[2] WHERE TG_OP<>'DELETE'
    ) changes GROUP BY deal_id,order_id,role HAVING sum(qty)<>0 OR sum(usd)<>0
    ORDER BY deal_id,order_id,role
  LOOP
    UPDATE live_order_authorizations SET
      open_rollback_buy_qty=open_rollback_buy_qty+CASE WHEN item.role='buy' THEN item.qty ELSE 0 END,
      open_rollback_sell_qty=open_rollback_sell_qty+CASE WHEN item.role='sell' THEN item.qty ELSE 0 END,
      open_rollback_buy_usd=open_rollback_buy_usd+CASE WHEN item.role='buy' THEN item.usd ELSE 0 END,
      open_rollback_sell_usd=open_rollback_sell_usd+CASE WHEN item.role='sell' THEN item.usd ELSE 0 END
    WHERE id=item.order_id AND order_id=id AND deal_id=item.deal_id;
    IF NOT FOUND AND TG_OP<>'DELETE' THEN
      RAISE EXCEPTION 'rollback has no original order authorization' USING ERRCODE='23514';
    END IF;
  END LOOP;
  RETURN NULL;
END $$;

CREATE FUNCTION public.guard_update_open_totals() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE before_qty numeric := 0; after_qty numeric := 0;
        before_usd numeric := 0; after_usd numeric := 0; item record;
BEGIN
  IF TG_OP <> 'INSERT' AND OLD.request->>'phase'='open' AND OLD.order_id IS NOT NULL THEN
    before_qty := guard_open_filled_qty(OLD.request,OLD.response,OLD.state);
    before_usd := guard_open_filled_usd(OLD.response,before_qty);
  END IF;
  IF TG_OP <> 'DELETE' AND NEW.request->>'phase'='open' AND NEW.order_id IS NOT NULL THEN
    after_qty := guard_open_filled_qty(NEW.request,NEW.response,NEW.state);
    after_usd := guard_open_filled_usd(NEW.response,after_qty);
  END IF;
  FOR item IN
    SELECT deal_id,order_id,role,sum(qty) AS qty,sum(usd) AS usd FROM (
      SELECT OLD.deal_id,OLD.order_id,OLD.request->>'legRole' AS role,-before_qty AS qty,-before_usd AS usd
      WHERE TG_OP<>'INSERT'
      UNION ALL
      SELECT NEW.deal_id,NEW.order_id,NEW.request->>'legRole',after_qty,after_usd WHERE TG_OP<>'DELETE'
    ) changes GROUP BY deal_id,order_id,role HAVING sum(qty)<>0 OR sum(usd)<>0
    ORDER BY deal_id,order_id,role
  LOOP
    IF item.role NOT IN ('buy','sell') OR item.role IS NULL THEN
      RAISE EXCEPTION 'invalid OPEN leg role' USING ERRCODE='23514';
    END IF;
    UPDATE live_order_authorizations SET
      open_filled_buy_qty=open_filled_buy_qty+CASE WHEN item.role='buy' THEN item.qty ELSE 0 END,
      open_filled_sell_qty=open_filled_sell_qty+CASE WHEN item.role='sell' THEN item.qty ELSE 0 END,
      open_filled_buy_usd=open_filled_buy_usd+CASE WHEN item.role='buy' THEN item.usd ELSE 0 END,
      open_filled_sell_usd=open_filled_sell_usd+CASE WHEN item.role='sell' THEN item.usd ELSE 0 END
    WHERE id=item.order_id AND order_id=id AND deal_id=item.deal_id;
    IF NOT FOUND AND TG_OP<>'DELETE' THEN
      RAISE EXCEPTION 'OPEN accounting has no original order authorization' USING ERRCODE='23514';
    END IF;
  END LOOP;
  RETURN NULL;
END $$;

CREATE FUNCTION public.guard_admission_facts(
    p_grant_id character varying,
    p_deal_id character varying,
    p_user_id bigint,
    p_authorization_id character varying,
    p_order_id character varying,
    p_opening boolean,
    p_wanted jsonb
) RETURNS TABLE(
    client_order_id text,
    grant_row jsonb,
    "authorization" jsonb,
    attempt public.guard_execution_attempts,
    pending jsonb,
    rollback_records jsonb,
    halted boolean,
    account_state text,
    exchange text,
    withdrawal_disabled boolean,
    credential_type text,
    entry_refusal text,
    order_filled_buy numeric,
    order_filled_sell numeric,
    order_turnover_buy numeric,
    order_turnover_sell numeric,
    order_fill_unproven boolean,
    unresolved boolean,
    unpublished boolean,
    position_unconfirmed boolean,
    fingerprint text
)
    LANGUAGE plpgsql STABLE
    SET plan_cache_mode TO 'force_generic_plan'
    AS $$
#variable_conflict use_column
BEGIN
  RETURN QUERY
  WITH shared AS MATERIALIZED (
    SELECT
      (SELECT jsonb_build_object(
          'user_id', g.user_id, 'deal_id', g.deal_id,
          'buy_account_id', g.buy_account_id, 'sell_account_id', g.sell_account_id,
          'buy_leg', g.buy_leg, 'sell_leg', g.sell_leg, 'anchor', g.anchor,
          'status', g.status, 'committed_at', g.committed_at,
          'open_sealed_at', g.open_sealed_at, 'position_ledger', g.position_ledger)
       FROM live_execution_grants g WHERE g.id = p_grant_id) AS grant_row,
      (SELECT jsonb_build_object(
          'id', auth.id, 'order_id', auth.order_id, 'status', auth.status, 'open_params', auth.open_params,
          'open_target', auth.open_target, 'allowance_base', auth.allowance_base)
       FROM live_order_authorizations auth
       WHERE p_opening AND auth.id = p_authorization_id AND auth.root_grant_id = p_grant_id
         AND auth.deal_id = p_deal_id AND auth.user_id = p_user_id AND auth.order_id = p_order_id) AS "authorization",
      (SELECT coalesce(jsonb_agg(jsonb_build_object(
          'order_id', pending.order_id, 'state', pending.state, 'request', pending.request,
          'response', pending.response, 'reservation_price', pending.reservation_price) ORDER BY pending.id), '[]')
       FROM guard_execution_attempts pending
       WHERE pending.deal_id = p_deal_id AND pending.state IN ('dispatching', 'unknown')) AS pending,
      coalesce((SELECT s.halted FROM guard_runtime_state s WHERE s.singleton), true) AS halted
  ), entry AS MATERIALIZED (
    -- In the order's own unit: what its entries hold net of proven rollbacks,
    -- and their turnover. A one-time order counts every entry it ever made,
    -- a continuous one the entries of the last day.
    SELECT original.id,
      CASE WHEN mode.usd THEN greatest(0, original.open_filled_buy_usd - original.open_rollback_buy_usd)
           ELSE greatest(0, original.open_filled_buy_qty - original.open_rollback_buy_qty) END AS filled_buy,
      CASE WHEN mode.usd THEN greatest(0, original.open_filled_sell_usd - original.open_rollback_sell_usd)
           ELSE greatest(0, original.open_filled_sell_qty - original.open_rollback_sell_qty) END AS filled_sell,
      CASE WHEN mode.continuous THEN recent.buy
           WHEN mode.usd THEN original.open_filled_buy_usd ELSE original.open_filled_buy_qty END AS turnover_buy,
      CASE WHEN mode.continuous THEN recent.sell
           WHEN mode.usd THEN original.open_filled_sell_usd ELSE original.open_filled_sell_qty END AS turnover_sell
    FROM live_order_authorizations original
    CROSS JOIN shared
    CROSS JOIN LATERAL (
      SELECT original.open_params #>> '{size,unit}' = 'usd' AS usd,
             shared."authorization" #>> '{open_params,budget}' = 'position' AS continuous
    ) mode
    CROSS JOIN LATERAL (
      SELECT coalesce(sum(opened.amount) FILTER (WHERE opened.role = 'buy'), 0) AS buy,
             coalesce(sum(opened.amount) FILTER (WHERE opened.role = 'sell'), 0) AS sell
      FROM (
        SELECT o.request ->> 'legRole' AS role,
               CASE WHEN mode.usd THEN guard_open_filled_usd(o.response, guard_open_filled_qty(o.request, o.response, o.state))
                    ELSE guard_open_filled_qty(o.request, o.response, o.state) END AS amount
        FROM guard_execution_attempts o
        WHERE mode.continuous AND o.deal_id = p_deal_id AND o.order_id = original.id
          AND o.request ->> 'phase' = 'open' AND o.created_at > now() - interval '1 day'
      ) opened
    ) recent
    WHERE p_opening AND original.id = p_order_id AND original.order_id = original.id
      AND original.deal_id = p_deal_id AND original.user_id = p_user_id
  ), facts AS MATERIALIZED (
    SELECT
      wanted.client_order_id, shared.grant_row, shared."authorization",
      (SELECT a FROM guard_execution_attempts a WHERE a.client_order_id = wanted.client_order_id) AS attempt,
      shared.pending,
      CASE WHEN wanted.rollback IS NOT NULL THEN (
        WITH scoped AS MATERIALIZED (
          SELECT r.id, r.client_order_id, r.state, r.request, r.response, r.created_at
          FROM guard_execution_attempts r
          WHERE r.deal_id = p_deal_id AND r.request ? 'metrics' AND r.order_id = p_order_id
            AND r.request #> '{metrics,scope}' = wanted.rollback -> 'scope'
            AND r.request #> '{metrics,target}' = wanted.rollback -> 'target'
        ), checkpoint AS (
          SELECT coalesce(max(c.id), 0) AS id FROM guard_execution_attempts c
          WHERE c.deal_id = p_deal_id AND c.created_at >= (SELECT min(created_at) FROM scoped)
            AND c.state IN ('terminal', 'acknowledged') AND c.request ->> 'phase' = 'close'
            AND NOT coalesce((c.response ->> 'unknown')::boolean, false)
            AND (c.response ->> 'filledQty')::numeric >
                coalesce((c.response #>> '{rollbackCredit,covered}')::numeric, 0)
        )
        SELECT coalesce(jsonb_agg(jsonb_build_object(
            'id', scoped.id, 'client_order_id', scoped.client_order_id, 'state', scoped.state,
            'request', scoped.request, 'response', scoped.response) ORDER BY scoped.id), '[]')
        FROM scoped WHERE scoped.id > (SELECT id FROM checkpoint)
      ) END AS rollback_records,
      shared.halted,
      account.state AS account_state, account.exchange,
      nullif(account.verification -> 'withdrawalDisabled', 'null'::jsonb) = 'true'::jsonb AS withdrawal_disabled,
      account.verification ->> 'credentialType' AS credential_type,
      CASE
        WHEN p_opening AND account.state = 'active' AND NOT coalesce((account.verification -> 'markets') ? wanted.market, false)
          THEN 'trading_permission_missing'
        WHEN p_opening AND account.state = 'active' AND active_key.verification_error IS NOT NULL
          AND NOT EXISTS (
            SELECT 1 FROM user_egress u
            JOIN account_egress_checks c ON c.egress_id = u.current_id AND c.account_id = wanted.account_id
               AND c.credential_version_id = active_key.id
            WHERE u.user_id = p_user_id AND c.status = 'ok'
              AND guard_can_reuse_verification(
                active_key.verification_error, active_key.verified_at, u.switched_at,
                account.verification -> 'withdrawalDisabled' = 'true'::jsonb,
                wanted.reverify_max_age_sec, clock_timestamp()
              )
          )
          THEN 'account_check_required'
        ELSE restriction.reason
      END AS entry_refusal,
      entry.filled_buy AS order_filled_buy, entry.filled_sell AS order_filled_sell,
      entry.turnover_buy AS order_turnover_buy, entry.turnover_sell AS order_turnover_sell,
      exists(SELECT 1 FROM guard_execution_attempts evidence
             WHERE evidence.deal_id = p_deal_id AND evidence.order_id = entry.id
               AND evidence.request ->> 'phase' = 'open' AND evidence.state = 'acknowledged'
               AND evidence.response -> 'unknown' = 'true'::jsonb) AS order_fill_unproven,
      exists(SELECT 1 FROM guard_execution_attempts other
             WHERE other.account_id = wanted.account_id
               AND ((other.request -> 'leg' ->> 'market') || ':' || CASE WHEN other.request -> 'leg' ->> 'market' = 'spot'
                    THEN upper(other.request -> 'leg' ->> 'baseAsset') ELSE other.request -> 'leg' ->> 'rawSymbol' END)
                   = wanted.position_key
               AND other.state IN ('dispatching', 'unknown')) AS unresolved,
      journal.unpublished_since IS NOT NULL AS unpublished,
      journal.confirmed IS NULL AS position_unconfirmed
    FROM jsonb_to_recordset(p_wanted) AS wanted(
      client_order_id text, account_id varchar, position_key text, market text, symbol text, rollback jsonb,
      reverify_max_age_sec double precision)
    CROSS JOIN shared
    -- These keys are unique. Per-leg lookups keep the generic plan from
    -- sizing joins to the estimated row count of jsonb_to_recordset.
    LEFT JOIN LATERAL (
      SELECT a.state, a.exchange, a.verification
      FROM user_exchange_accounts a WHERE a.id = wanted.account_id LIMIT 1
    ) account ON true
    LEFT JOIN LATERAL (
      SELECT k.id, k.verification_error, k.verified_at FROM exchange_credential_versions k
      WHERE p_opening AND k.account_id = wanted.account_id AND k.status = 'active' LIMIT 1
    ) active_key ON true
    LEFT JOIN guard_entry_restrictions restriction ON restriction.credential_version_id = active_key.id
      AND restriction.market = wanted.market AND restriction.symbol = wanted.symbol
    LEFT JOIN LATERAL (
      SELECT j.unpublished_since, j.confirmed FROM guard_position_journal j
      WHERE j.account_id = wanted.account_id AND j.position_key = wanted.position_key LIMIT 1
    ) journal ON true
    LEFT JOIN entry ON true
  )
  SELECT facts.*, md5(string_agg(facts::text, '|') OVER (
      ORDER BY facts.client_order_id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING))
  FROM facts;
END $$;

CREATE TRIGGER guard_execution_open_rollback AFTER INSERT OR DELETE OR UPDATE ON public.guard_execution_attempts FOR EACH ROW EXECUTE FUNCTION public.guard_update_open_rollback();

CREATE TRIGGER guard_execution_open_totals AFTER INSERT OR DELETE OR UPDATE OF state, response, request, order_id, deal_id ON public.guard_execution_attempts FOR EACH ROW EXECUTE FUNCTION public.guard_update_open_totals();

INSERT INTO public.guard_runtime_state(singleton, halted) VALUES (true, true);

do $$ declare name text; begin
  foreach name in array array['nda_executor','nda_executor_owner'] loop
    if not exists(select 1 from pg_roles where rolname=name) then
      execute format('create role %I nologin', name);
    end if;
  end loop;
end $$;
revoke create on schema public from public;
revoke all on all tables in schema public from public;
revoke all on all sequences in schema public from public;
grant usage on schema public to nda_executor;
grant select,insert,update,delete on all tables in schema public to nda_executor;
grant usage,select on all sequences in schema public to nda_executor;
revoke all on schema_migrations from nda_executor;
do $$ declare item record; begin
  for item in select tablename from pg_tables where schemaname='public'
              and tablename <> 'schema_migrations' loop
    execute format('alter table public.%I owner to nda_executor_owner',item.tablename);
  end loop;
end $$;
