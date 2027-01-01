-module(parrot_partition).
-export([partition_for/5, partition_for/6, routing_key/7, routing_key/8]).

%% Versioned logical partition hashing shared with parrot-node and other SDKs.

partition_for(Mode, Count, Seed, Codec, Key0) ->
    partition_for(Mode, Count, Seed, Codec, Key0, sha256).

partition_for(Mode, Count, Seed, Codec, Key0, Algorithm) ->
    Key = to_binary(Key0),
    validate(Mode, Count, Seed, Codec, Algorithm, Key),
    case Mode of
        direct -> 0;
        partitioned ->
            Prefix = case Algorithm of
                         sha256 -> <<"parrot-partition-v1">>;
                         'fnv1a-split-mix64' -> <<"parrot-partition-fnv1a-split-mix64-v1">>;
                         fnv1a -> <<"parrot-partition-fnv1a-split-mix64-v1">>
                     end,
            Length = case Codec of utf8 -> <<(byte_size(Key)):64/unsigned-big>>;
                                  'length-prefixed' -> <<(byte_size(Key)):32/unsigned-big>> end,
            Input = <<Prefix/binary, Seed:64/unsigned-big, Length/binary, Key/binary>>,
            Value = case Algorithm of
                        sha256 ->
                            Digest = crypto:hash(sha256, Input),
                            binary:decode_unsigned(binary:part(Digest, 0, 8));
                        'fnv1a-split-mix64' -> fnv1a_split_mix64(Input);
                        fnv1a -> fnv1a_split_mix64(Input)
                    end,
            Value rem Count
    end.

routing_key(Layout0, Revision, Mode, Count, Seed, Codec, Key0) ->
    routing_key(Layout0, Revision, Mode, Count, Seed, Codec, Key0, sha256).

routing_key(Layout0, Revision, Mode, Count, Seed, Codec, Key0, Algorithm) ->
    Layout = to_binary(Layout0),
    Key = to_binary(Key0),
    true = byte_size(Layout) > 0 andalso byte_size(Layout) =< 128,
    true = Revision > 0,
    Part = partition_for(Mode, Count, Seed, Codec, Key, Algorithm),
    case Mode of
        direct -> Key;
        partitioned -> iolist_to_binary(io_lib:format("~s@~B:~8..0B", [Layout, Revision, Part]))
    end.

validate(Mode, Count, Seed, Codec, Algorithm, Key) ->
    true = (Mode =:= direct orelse Mode =:= partitioned),
    true = is_integer(Count) andalso Count >= 1 andalso Count =< 1048576,
    true = (Mode =/= direct orelse Count =:= 1),
    true = is_integer(Seed) andalso Seed >= 0 andalso Seed < (1 bsl 64),
    true = (Codec =:= utf8 orelse Codec =:= 'length-prefixed'),
    true = (Algorithm =:= sha256 orelse Algorithm =:= 'fnv1a-split-mix64' orelse Algorithm =:= fnv1a),
    true = valid_segment(Key),
    ok.

fnv1a_split_mix64(Data) ->
    Mask = (1 bsl 64) - 1,
    Hash = lists:foldl(fun(Byte, Acc) -> ((Acc bxor Byte) * 16#100000001B3) band Mask end,
                       16#CBF29CE484222325, binary_to_list(Data)),
    Value0 = (Hash + 16#9E3779B97F4A7C15) band Mask,
    Value1 = ((Value0 bxor (Value0 bsr 30)) * 16#BF58476D1CE4E5B9) band Mask,
    Value2 = ((Value1 bxor (Value1 bsr 27)) * 16#94D049BB133111EB) band Mask,
    (Value2 bxor (Value2 bsr 31)) band Mask.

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
