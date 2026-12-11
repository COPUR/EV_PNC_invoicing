package com.evpnc.invoicing.outbox;
/** Operational lifecycle state of the background outbox relay worker. */
public enum OutboxRelayState { RUNNING, PAUSED, RESTARTING, STOPPED }
