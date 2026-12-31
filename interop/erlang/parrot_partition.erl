-module(parrot_partition).
-export([partition_for/5, routing_key/7]).

%% Versioned logical partition hashing shared with parrot-node and other SDKs.

partition_for(Mode, Count, Seed, Codec, Key0) ->
    Key = to_binary(Key0),
    validate(Mode, Count, Seed, Codec, Key),
    case Mode of
        direct -> 0;
        partitioned ->
            Prefix = <<"parrot-partition-v1">>,
            Length = case Codec of utf8 -> <<(byte_size(Key)):64/unsigned-big>>;
                                  'length-prefixed' -> <<(byte_size(Key)):32/unsigned-big>> end,
            Digest = crypto:hash(sha256, <<Prefix/binary, Seed:64/unsigned-big, Length/binary, Key/binary>>),
            binary:decode_unsigned(binary:part(Digest, 0, 8)) rem Count
    end.

routing_key(Layout0, Revision, Mode, Count, Seed, Codec, Key0) ->
    Layout = to_binary(Layout0),
    Key = to_binary(Key0),
    true = byte_size(Layout) > 0 andalso byte_size(Layout) =< 128,
    true = Revision > 0,
    Part = partition_for(Mode, Count, Seed, Codec, Key),
    case Mode of
        direct -> Key;
        partitioned -> iolist_to_binary(io_lib:format("~s@~B:~8..0B", [Layout, Revision, Part]))
    end.

validate(Mode, Count, Seed, Codec, Key) ->
    true = (Mode =:= direct orelse Mode =:= partitioned),
    true = is_integer(Count) andalso Count >= 1 andalso Count =< 1048576,
    true = (Mode =/= direct orelse Count =:= 1),
    true = is_integer(Seed) andalso Seed >= 0 andalso Seed < (1 bsl 64),
    true = (Codec =:= utf8 orelse Codec =:= 'length-prefixed'),
    true = valid_segment(Key),
    ok.

valid_segment(Key) ->
    byte_size(Key) > 0 andalso byte_size(Key) =< 256 andalso
    Key =/= <<"." >> andalso Key =/= <<".." >> andalso
    lists:all(fun(B) -> (B >= $A andalso B =< $Z) orelse
                         (B >= $a andalso B =< $z) orelse
                         (B >= $0 andalso B =< $9) orelse
                         B =:= $- orelse B =:= $_ orelse B =:= $. end,
              binary_to_list(Key)).

to_binary(Value) when is_binary(Value) -> Value;
to_binary(Value) when is_list(Value) -> unicode:characters_to_binary(Value).
