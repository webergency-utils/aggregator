import { objectStringify } from '@webergency-utils/object-hash';

const nextTick = typeof process !== 'undefined' && typeof process.nextTick === 'function'
    ? process.nextTick.bind( process )
    : queueMicrotask;

const MAX_TIMEOUT_MS = 2_147_483_647;
const nowMs = () => performance.now();
const EMPTY_OBJ: Record<any, any> = Object.create( null );
const EMPTY_ARGS: any[] = [];

const isThenable = ( value: any ): value is PromiseLike<any> =>
    value !== null && ( typeof value === 'object' || typeof value === 'function' ) && typeof value.then === 'function';

const serializeArgs = ( args: any[]): string =>
{
    if( args.length === 1 )
    {
        const a = args[0];
        const t = typeof a;

        if( t === 'string' ){ return 's' + a }

        if( t === 'number' ){ return 'n' + a }

        if( t === 'boolean' ){ return a ? 't' : 'f' }

        if( a === undefined ){ return 'u' }

        if( a === null ){ return 'z' }
    }

    return objectStringify( args );
};

const setKey = ( target: Record<any, any>, key: any, value: any ) =>
{
    if( key === '__proto__' )
    {
        Object.defineProperty( target, key, { value, enumerable : true, configurable : true, writable : true });
    }
    else { target[key] = value }
};

export class AggregatorBatchError extends Error
{
    errors   : Record<any, Error>;
    resolved : Record<any, any>;

    constructor( errors: Record<any, Error>, resolved: Record<any, any> )
    {
        super( `Batch failed for ${ Object.keys( errors ).length } key(s)` );
        this.name = 'AggregatorBatchError';
        this.errors = errors;
        this.resolved = resolved;
    }

    toString()
    {
        return `AggregatorBatchError: failed keys [ ${ Object.keys( this.errors ).join( ', ' ) } ]`;
    }

    toJSON()
    {
        return { name : 'AggregatorBatchError', keys : Object.keys( this.errors ) };
    }
}

type Call =
    {
        key     : any
        idx     : number
        keys    : any[] | undefined
        resolve : ( result: any ) => void
        reject  : ( err: any ) => void
    };

type Aggregate<ID> =
    {
        id          : string
        ids         : Map<any, number>
        list        : ID[]
        args        : any[]
        calls       : Call[]
        completion? : Promise<void>
        done?       : () => void
    };

type PendingGroup<ID> =
    {
        aggregates : Set<Aggregate<ID>>
        single     : Aggregate<ID> | undefined
        keyIndex   : Map<any, Aggregate<ID>> | undefined
    };

export type AggregatorOptions<ID = any> =
    {
        limit?       : number
        delay?       : number
        timeout?     : number
        normalizeID? : ( id: ID ) => any
    };

export type AggregatorCallback<ID, V> = ( ids: ID[], ...args: any[]) => Record<any, V | Error> | ( V | Error )[] | Promise<Record<any, V | Error> | ( V | Error )[]>;

export default class Aggregator<ID, V>
{
    #callback           : AggregatorCallback<ID, V>;
    #aggregates         : Map<string, Aggregate<ID>> = new Map();
    #pending_aggregates : Map<string, PendingGroup<ID>> = new Map();
    #defaultAggregate   : Aggregate<ID> | undefined;
    #defaultPending     : PendingGroup<ID> | undefined;
    #aggregating = false;
    #paused = false;
    #flushId = 0;
    #limit              : number;
    #delay              : number;
    #timeout            : number | undefined;
    #normalizeID        : (( id: ID ) => any ) | undefined;
    #timer              : ReturnType<typeof setTimeout> | undefined;
    #timeoutQueue       : Map<Aggregate<ID>, number> = new Map();
    #timeoutTimer       : ReturnType<typeof setTimeout> | undefined;

    constructor( callback: AggregatorCallback<ID, V>, options?: AggregatorOptions<ID> )
    {
        if( options?.limit !== undefined && ( !( options.limit >= 1 ) || ( !Number.isInteger( options.limit ) && options.limit !== Infinity )))
        {
            throw new RangeError( 'Aggregator limit must be a positive integer or Infinity' );
        }

        if( options?.timeout !== undefined && ( !Number.isFinite( options.timeout ) || options.timeout < 0 ))
        {
            throw new RangeError( 'Aggregator timeout must be a finite non-negative number' );
        }

        if( options?.delay !== undefined && !Number.isFinite( options.delay ))
        {
            throw new RangeError( 'Aggregator delay must be a finite number' );
        }

        this.#callback = callback;
        this.#limit = options?.limit ?? Infinity;
        this.#delay = options?.delay ?? 0;
        this.#timeout = options?.timeout;
        this.#normalizeID = options?.normalizeID;
    }

    pause()
    {
        this.#paused = true;

        if( this.#aggregating )
        {
            if( this.#timer !== undefined )
            {
                clearTimeout( this.#timer );
                this.#timer = undefined;
            }

            this.#aggregating = false;
            this.#flushId++;
        }
    }

    resume()
    {
        this.#paused = false;

        if( this.#aggregates.size > 0 )
        {
            this.#schedule_flush();
        }
    }

    #queue_timeout( aggregate: Aggregate<ID> )
    {
        const deadline = nowMs() + this.#timeout!;

        this.#timeoutQueue.set( aggregate, deadline );

        this.#schedule_timeout();
    }

    #schedule_timeout()
    {
        if( this.#timeoutTimer !== undefined || this.#timeoutQueue.size === 0 ){ return }

        const nextDeadline = this.#timeoutQueue.values().next().value!;
        const remaining = nextDeadline - nowMs();
        const delay = remaining <= 0 ? 0 : Math.min( MAX_TIMEOUT_MS, Math.ceil( remaining ));

        this.#timeoutTimer = setTimeout(() => this.#dispatch_timeouts(), delay );
    }

    #dispatch_timeouts()
    {
        this.#timeoutTimer = undefined;

        const now = nowMs();

        for( const [ aggregate, deadline ] of this.#timeoutQueue )
        {
            if( deadline > now ){ break }

            this.#reject( aggregate, new Error( `Timeout of ${ this.#timeout }ms exceeded` ));
        }

        this.#schedule_timeout();
    }

    #add_pending( aggregate: Aggregate<ID> )
    {
        const id = aggregate.id;
        const isDefault = id === '';
        let group = isDefault ? this.#defaultPending : this.#pending_aggregates.get( id );

        if( !group )
        {
            group = { aggregates : new Set([ aggregate ]), single : aggregate, keyIndex : undefined };
            this.#pending_aggregates.set( id, group );

            if( isDefault ){ this.#defaultPending = group }

            return;
        }

        group.aggregates.add( aggregate );
        group.single = undefined;

        if( group.keyIndex !== undefined )
        {
            for( const k of aggregate.ids.keys())
            {
                group.keyIndex.set( k, aggregate );
            }
        }
    }

    #remove_pending( aggregate: Aggregate<ID> )
    {
        const id = aggregate.id;
        const isDefault = id === '';
        const group = isDefault ? this.#defaultPending : this.#pending_aggregates.get( id );

        if( !group ){ return }

        group.aggregates.delete( aggregate );

        if( group.aggregates.size === 0 )
        {
            this.#pending_aggregates.delete( id );

            if( isDefault ){ this.#defaultPending = undefined }

            return;
        }

        if( group.keyIndex !== undefined )
        {
            for( const k of aggregate.ids.keys())
            {
                if( group.keyIndex.get( k ) === aggregate )
                {
                    group.keyIndex.delete( k );
                }
            }
        }

        if( group.aggregates.size === 1 )
        {
            group.single = group.aggregates.values().next().value;
            group.keyIndex = undefined;
        }
    }

    #find_pending( group: PendingGroup<ID>, key: any ): Aggregate<ID> | undefined
    {
        if( group.single !== undefined )
        {
            return group.single.ids.has( key ) ? group.single : undefined;
        }

        let keyIndex = group.keyIndex;

        if( keyIndex === undefined )
        {
            keyIndex = new Map();

            for( const agg of group.aggregates )
            {
                for( const k of agg.ids.keys())
                {
                    keyIndex.set( k, agg );
                }
            }

            group.keyIndex = keyIndex;
        }

        return keyIndex.get( key );
    }

    #complete( aggregate: Aggregate<ID> )
    {
        aggregate.calls = [];

        if( this.#timeoutQueue.size > 0 && this.#timeoutQueue.delete( aggregate ) && this.#timeoutQueue.size === 0 && this.#timeoutTimer !== undefined )
        {
            clearTimeout( this.#timeoutTimer );
            this.#timeoutTimer = undefined;
        }

        if( this.#aggregates.get( aggregate.id ) === aggregate )
        {
            this.#aggregates.delete( aggregate.id );

            if( aggregate.id === '' ){ this.#defaultAggregate = undefined }

            if( this.#aggregates.size === 0 && this.#aggregating )
            {
                if( this.#timer !== undefined )
                {
                    clearTimeout( this.#timer );
                    this.#timer = undefined;
                }

                this.#aggregating = false;
                this.#flushId++;
            }
        }

        this.#remove_pending( aggregate );

        aggregate.done?.();
    }

    #reject( aggregate: Aggregate<ID>, err: any )
    {
        const calls = aggregate.calls;

        for( let i = 0; i < calls.length; i++ )
        {
            calls[i].reject( err );
        }

        this.#complete( aggregate );
    }

    #resolve( aggregate: Aggregate<ID>, result: any )
    {
        const isArray = Array.isArray( result );
        const isNullProto = !isArray && Object.getPrototypeOf( result ) === null;
        const calls = aggregate.calls;

        for( let c = 0; c < calls.length; c++ )
        {
            const call = calls[c];
            const keys = call.keys;

            if( keys !== undefined )
            {
                const len = keys.length;
                const values = new Array( len );
                let hasError = false;

                for( let i = 0; i < len; i++ )
                {
                    const key = keys[i];
                    const val = isArray
                        ? result[aggregate.ids.get( key )!]
                        : (( isNullProto || Object.hasOwn( result, key )) ? result[key] : undefined );

                    if( val instanceof Error ){ hasError = true }

                    values[i] = val;
                }

                if( hasError )
                {
                    const errors: Record<any, Error> = {}, resolved: Record<any, any> = {};

                    for( let i = 0; i < len; i++ )
                    {
                        const val = values[i];

                        setKey( val instanceof Error ? errors : resolved, keys[i], val );
                    }

                    call.reject( new AggregatorBatchError( errors, resolved ));
                }
                else { call.resolve( values ) }
            }
            else
            {
                const key = call.key;
                const value = isArray
                    ? result[call.idx]
                    : (( isNullProto || Object.hasOwn( result, key )) ? result[key] : undefined );

                value instanceof Error ? call.reject( value ) : call.resolve( value );
            }
        }

        this.#complete( aggregate );
    }

    #merge_and_resolve_chunks( aggregate: Aggregate<ID>, chunkResults: any[], totalLen: number )
    {
        const limit = this.#limit;
        const chunkCount = chunkResults.length;
        let allArrays = true;

        for( let i = 0; i < chunkCount; i++ )
        {
            if( !Array.isArray( chunkResults[i]))
            {
                allArrays = false;
                break;
            }
        }

        if( allArrays )
        {
            const combined = new Array( totalLen );

            for( let i = 0; i < chunkCount; i++ )
            {
                const chunkResult = chunkResults[i] as any[];
                const offset = i * limit;
                const len = Math.min( limit, totalLen - offset );

                for( let j = 0; j < len; j++ )
                {
                    combined[offset + j] = chunkResult[j];
                }
            }

            this.#resolve( aggregate, combined );

            return;
        }

        const combined: Record<any, any> = Object.create( null );
        let keys: any[] | undefined;

        for( let i = 0; i < chunkCount; i++ )
        {
            const chunkResult = chunkResults[i];

            if( Array.isArray( chunkResult ))
            {
                keys ??= [ ...aggregate.ids.keys() ];

                const offset = i * limit;
                const len = Math.min( limit, totalLen - offset );

                for( let j = 0; j < len; j++ )
                {
                    combined[keys[offset + j]] = chunkResult[j];
                }
            }
            else if( chunkResult && typeof chunkResult === 'object' )
            {
                Object.assign( combined, chunkResult );
            }
        }

        this.#resolve( aggregate, combined );
    }

    #execute_aggregate( aggregate: Aggregate<ID> )
    {
        const ids = aggregate.list;
        const limit = this.#limit;

        if( ids.length <= limit )
        {
            let res: any;

            try
            {
                res = aggregate.args.length
                    ? this.#callback( ids, ...aggregate.args )
                    : this.#callback( ids );
            }
            catch( err )
            {
                this.#reject( aggregate, err );

                return;
            }

            if( isThenable( res ))
            {
                const promise = res instanceof Promise ? res : Promise.resolve( res );

                promise.then(
                    chunkResult => this.#resolve( aggregate, chunkResult && typeof chunkResult === 'object' ? chunkResult : EMPTY_OBJ ),
                    err => this.#reject( aggregate, err )
                );

                return;
            }

            this.#resolve( aggregate, res && typeof res === 'object' ? res : EMPTY_OBJ );

            return;
        }

        const totalLen = ids.length;
        const chunkCount = Math.ceil( totalLen / limit );
        const results = new Array( chunkCount );
        const args = aggregate.args;
        const hasArgs = args.length > 0;
        let hasPromise = false;

        for( let i = 0; i < chunkCount; i++ )
        {
            const offset = i * limit;
            const chunk = ids.slice( offset, offset + limit );

            try
            {
                const res = hasArgs
                    ? this.#callback( chunk, ...args )
                    : this.#callback( chunk );

                if( isThenable( res ))
                {
                    hasPromise = true;
                    results[i] = res instanceof Promise ? res : Promise.resolve( res );
                }
                else
                {
                    results[i] = res;
                }
            }
            catch( err )
            {
                if( !hasPromise )
                {
                    this.#reject( aggregate, err );

                    return;
                }

                results[i] = Promise.reject( err );
            }
        }

        if( !hasPromise )
        {
            this.#merge_and_resolve_chunks( aggregate, results, totalLen );

            return;
        }

        Promise.all( results ).then(
            chunkResults => this.#merge_and_resolve_chunks( aggregate, chunkResults, totalLen ),
            err => this.#reject( aggregate, err )
        );
    }

    #aggregated_calls()
    {
        this.#aggregating = false;
        this.#timer = undefined;
        this.#flushId++;
        this.#defaultAggregate = undefined;

        const size = this.#aggregates.size;

        if( size === 1 )
        {
            const only = this.#aggregates.values().next().value!;

            this.#aggregates.clear();
            this.#add_pending( only );
            this.#execute_aggregate( only );

            return;
        }

        const aggregates = [ ...this.#aggregates.values() ];

        this.#aggregates.clear();

        for( let i = 0; i < aggregates.length; i++ )
        {
            const aggregate = aggregates[i];

            this.#add_pending( aggregate );
            this.#execute_aggregate( aggregate );
        }
    }

    #schedule_flush()
    {
        if( this.#paused || this.#aggregating ){ return }

        this.#aggregating = true;

        if( this.#delay > 0 )
        {
            this.#timer = setTimeout(() => this.#aggregated_calls(), Math.min( MAX_TIMEOUT_MS, this.#delay ));
        }
        else
        {
            const flushId = ++this.#flushId;

            nextTick(() =>
            {
                if( this.#flushId === flushId )
                {
                    this.#aggregated_calls();
                }
            });
        }
    }

    #get_or_create_aggregate( aggregateID: string, args: any[])
    {
        if( aggregateID === '' )
        {
            let aggregate = this.#defaultAggregate;

            if( aggregate === undefined )
            {
                aggregate = { id : '', ids : new Map(), list : [], args : EMPTY_ARGS, calls : [] };
                this.#defaultAggregate = aggregate;
                this.#aggregates.set( '', aggregate );

                if( this.#timeout !== undefined )
                {
                    this.#queue_timeout( aggregate );
                }
            }

            return aggregate;
        }

        let aggregate = this.#aggregates.get( aggregateID );

        if( aggregate === undefined )
        {
            this.#aggregates.set( aggregateID, aggregate = { id : aggregateID, ids : new Map(), list : [], args, calls : [] });

            if( this.#timeout !== undefined )
            {
                this.#queue_timeout( aggregate );
            }
        }

        return aggregate;
    }

    #add_id( aggregate: Aggregate<ID>, key: any, id: ID )
    {
        let idx = aggregate.ids.get( key );

        if( idx === undefined )
        {
            idx = aggregate.list.length;
            aggregate.ids.set( key, idx );
            aggregate.list.push( id );
        }

        return idx;
    }

    execute( id: ID, ...args: any[]): Promise<V>;
    execute( ids: ID[], ...args: any[]): Promise<V[]>;
    execute( ids: ID | ID[], ...args: any[])
    {
        if( Array.isArray( ids ) && !ids.length ){ return Promise.resolve([]) }

        return new Promise(( resolve, reject ) =>
        {
            const hasArgs = args.length > 0;
            const aggregateID = hasArgs ? serializeArgs( args ) : '';
            const pending = hasArgs
                ? ( this.#pending_aggregates.size > 0 ? this.#pending_aggregates.get( aggregateID ) : undefined )
                : this.#defaultPending;

            if( Array.isArray( ids ))
            {
                const normalize = this.#normalizeID;
                let keys: any[];

                if( normalize !== undefined )
                {
                    keys = new Array( ids.length );

                    for( let i = 0; i < ids.length; i++ )
                    {
                        keys[i] = normalize( ids[i]);
                    }
                }
                else { keys = ids }

                if( pending !== undefined )
                {
                    let matchMap: Map<Aggregate<ID>, any[]> | undefined;
                    let seenMatched: Set<any> | undefined;
                    let uniqueRemaining: Map<any, ID> | undefined;

                    for( let i = 0; i < ids.length; i++ )
                    {
                        const key = keys[i];
                        const matchedAgg = this.#find_pending( pending, key );

                        if( matchedAgg !== undefined )
                        {
                            if( matchMap === undefined )
                            {
                                matchMap = new Map();
                                seenMatched = new Set();

                                if( i > 0 )
                                {
                                    uniqueRemaining = new Map();

                                    for( let j = 0; j < i; j++ )
                                    {
                                        uniqueRemaining.set( keys[j], ids[j]);
                                    }
                                }
                            }

                            if( !seenMatched!.has( key ))
                            {
                                seenMatched!.add( key );
                                let list = matchMap.get( matchedAgg );

                                if( list === undefined )
                                {
                                    matchMap.set( matchedAgg, list = []);
                                }

                                list.push( key );
                            }
                        }
                        else if( matchMap !== undefined )
                        {
                            ( uniqueRemaining ??= new Map()).set( key, ids[i]);
                        }
                    }

                    if( matchMap !== undefined )
                    {
                        const remainingCount = uniqueRemaining !== undefined ? uniqueRemaining.size : 0;
                        const result = new Map<any, any>();
                        const failedKeys = new Map<any, any>();
                        const original_resolve = resolve, original_reject = reject, original_keys = keys;
                        let pendingCount = matchMap.size + ( remainingCount > 0 ? 1 : 0 );

                        const done = () =>
                        {
                            if( --pendingCount > 0 ){ return }

                            const len = original_keys.length;

                            if( failedKeys.size > 0 )
                            {
                                const errors: Record<any, Error> = {}, resolved: Record<any, any> = {};

                                for( let i = 0; i < len; i++ )
                                {
                                    const key = original_keys[i];

                                    if( failedKeys.has( key ))
                                    {
                                        setKey( errors, key, failedKeys.get( key ));
                                    }
                                    else
                                    {
                                        setKey( resolved, key, result.get( key ));
                                    }
                                }

                                original_reject( new AggregatorBatchError( errors, resolved ));

                                return;
                            }

                            const values = new Array( len );

                            for( let i = 0; i < len; i++ )
                            {
                                values[i] = result.get( original_keys[i]);
                            }

                            original_resolve( values );
                        };

                        const recordResolved = ( batchKeys: any[], partialResult: any[]) =>
                        {
                            for( let i = 0; i < batchKeys.length; i++ )
                            {
                                result.set( batchKeys[i], partialResult[i]);
                            }

                            done();
                        };

                        const recordRejected = ( batchKeys: any[], err: any ) =>
                        {
                            if( err instanceof AggregatorBatchError )
                            {
                                for( let i = 0; i < batchKeys.length; i++ )
                                {
                                    const key = batchKeys[i];

                                    if( Object.hasOwn( err.errors, key ))
                                    {
                                        failedKeys.set( key, err.errors[key]);
                                    }
                                    else
                                    {
                                        result.set( key, err.resolved[key]);
                                    }
                                }
                            }
                            else
                            {
                                for( let i = 0; i < batchKeys.length; i++ )
                                {
                                    failedKeys.set( batchKeys[i], err );
                                }
                            }

                            done();
                        };

                        for( const [ matchedAgg, matchedKeys ] of matchMap )
                        {
                            matchedAgg.calls.push(
                                {
                                    key     : undefined,
                                    idx     : -1,
                                    keys    : matchedKeys,
                                    resolve : ( partial_result: any ) => recordResolved( matchedKeys, partial_result ),
                                    reject  : ( err: any ) => recordRejected( matchedKeys, err )
                                });
                        }

                        if( remainingCount === 0 )
                        {
                            return;
                        }

                        const remainingKeys = [ ...uniqueRemaining!.keys() ];
                        const aggregate = this.#get_or_create_aggregate( aggregateID, hasArgs ? args : EMPTY_ARGS );

                        for( const [ key, id ] of uniqueRemaining! )
                        {
                            this.#add_id( aggregate, key, id );
                        }

                        aggregate.calls.push(
                            {
                                key     : undefined,
                                idx     : -1,
                                keys    : remainingKeys,
                                resolve : ( partial_result: any ) => recordResolved( remainingKeys, partial_result ),
                                reject  : ( err: any ) => recordRejected( remainingKeys, err )
                            });

                        this.#schedule_flush();

                        return;
                    }
                }

                const aggregate = this.#get_or_create_aggregate( aggregateID, hasArgs ? args : EMPTY_ARGS );

                for( let i = 0; i < ids.length; i++ )
                {
                    this.#add_id( aggregate, keys[i], ids[i]);
                }

                aggregate.calls.push({ key : undefined, idx : -1, keys, resolve : resolve as ( result: any ) => void, reject });

                this.#schedule_flush();

                return;
            }

            const key = this.#normalizeID !== undefined ? this.#normalizeID( ids ) : ids;

            if( pending !== undefined )
            {
                const matchedAgg = this.#find_pending( pending, key );

                if( matchedAgg !== undefined )
                {
                    matchedAgg.calls.push({ key, idx : matchedAgg.ids.get( key )!, keys : undefined, resolve, reject });

                    return;
                }
            }

            const aggregate = this.#get_or_create_aggregate( aggregateID, hasArgs ? args : EMPTY_ARGS );
            const idx = this.#add_id( aggregate, key, ids );

            aggregate.calls.push({ key, idx, keys : undefined, resolve : resolve as ( result: any ) => void, reject });

            this.#schedule_flush();
        });
    }

    async drain()
    {
        while( this.#aggregates.size || this.#pending_aggregates.size )
        {
            if( this.#aggregates.size )
            {
                if( this.#timer !== undefined )
                {
                    clearTimeout( this.#timer );
                }

                this.#aggregated_calls();
            }

            const promises: Promise<void>[] = [];

            for( const group of this.#pending_aggregates.values())
            {
                for( const aggregate of group.aggregates )
                {
                    promises.push( aggregate.completion ??= new Promise<void>( resolve => { aggregate.done = resolve }));
                }
            }

            if( promises.length > 0 )
            {
                await Promise.all( promises );
            }
        }
    }
}

export { Aggregator };
