export interface GroupMember {
  readonly memberId: string;
  groupInstanceId: string | null;
  clientId: string;
  clientHost: string;
  protocolType: string;
  protocols: Map<string, Uint8Array>;
  sessionTimeoutMs: number;
  rebalanceTimeoutMs: number;
  joined: boolean;
  assignment: Uint8Array;
  heartbeatTimer: ReturnType<typeof setTimeout> | undefined;
}

export interface JoinGroupResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly generationId: number;
  readonly protocolType: string | null;
  readonly protocolName: string | null;
  readonly leader: string;
  readonly memberId: string;
  readonly skipAssignment: boolean;
  readonly members: readonly {
    readonly memberId: string;
    readonly groupInstanceId: string | null;
    readonly metadata: Uint8Array;
  }[];
}

export interface SyncGroupResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly protocolType: string | null;
  readonly protocolName: string | null;
  readonly assignment: Uint8Array;
}

export interface JoinWaiter {
  readonly memberId: string;
  readonly resolve: (response: JoinGroupResponse) => void;
  readonly signal: AbortSignal | undefined;
  readonly onAbort: (() => void) | undefined;
}

export interface SyncWaiter {
  readonly memberId: string;
  readonly resolve: (response: SyncGroupResponse) => void;
  readonly timer?: ReturnType<typeof setTimeout> | undefined;
  readonly signal: AbortSignal | undefined;
  readonly onAbort: (() => void) | undefined;
}

export interface ConsumerGroup {
  readonly groupId: string;
  readonly members: Map<string, GroupMember>;
  readonly joinWaiters: JoinWaiter[];
  readonly syncWaiters: SyncWaiter[];
  readonly assignments: Map<string, Uint8Array>;
  pendingSyncMemberIds?: Set<string> | undefined;
  pendingJoinMemberIds?: Set<string> | undefined;
  syncTimer?: ReturnType<typeof setTimeout> | undefined;
  newMemberAdded?: boolean | undefined;
  initialRebalanceRemainingMs?: number | undefined;
  initialRebalanceCurrentDelayMs?: number | undefined;
  state: 'empty' | 'preparing' | 'completing' | 'stable';
  generationId: number;
  leaderId: string;
  protocolType: string;
  protocolName: string;
  currentStateTimestamp: bigint;
  persisted: boolean;
  simple?: boolean | undefined;
  rebalanceTimer: ReturnType<typeof setTimeout> | undefined;
  initialRebalanceDelay: boolean;
}
