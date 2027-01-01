-module(test_partition_layout).
-export([run/0]).

run() ->
    {ok, Raw} = file:read_file("../../protocol/vectors/partition-layout-v1.tsv"),
    Rows = [parse(Line) || Line <- binary:split(Raw, <<"\n">>, [global]),
                       Line =/= <<>>, binary:at(Line, 0) =/= $#],
    [ok = check(Row) || Row <- Rows],
    {ok, AlgorithmRaw} = file:read_file("../../protocol/vectors/partition-layout-algorithms-v1.tsv"),
    AlgorithmRows = [parse_algorithm(Line) || Line <- binary:split(AlgorithmRaw, <<"\n">>, [global]),
                                    Line =/= <<>>, binary:at(Line, 0) =/= $#],
    [ok = check_algorithm(Row) || Row <- AlgorithmRows],
    io:format("partition layout vectors: ~p~n", [length(Rows)]),
    ok.

parse(Line) -> list_to_tuple(binary:split(Line, <<"\t">>, [global])).

parse_algorithm(Line) -> list_to_tuple(binary:split(Line, <<"\t">>, [global])).

check({Name, Mode0, Layout, Revision0, Count0, Seed0, Codec0, Key, Part0, Route}) ->
    Mode = binary_to_atom(Mode0, utf8),
    Codec = case Codec0 of <<"utf8">> -> utf8; <<"length-prefixed">> -> 'length-prefixed' end,
    Revision = binary_to_integer(Revision0),
    Count = binary_to_integer(Count0),
    Seed = binary_to_integer(Seed0),
    Expected = binary_to_integer(Part0),
    Expected = parrot_partition:partition_for(Mode, Count, Seed, Codec, Key),
    Route = parrot_partition:routing_key(Layout, Revision, Mode, Count, Seed, Codec, Key),
    io:format("~s ok~n", [Name]),
    ok.

check_algorithm({Name, Algorithm0, Mode0, Layout, Revision0, Count0, Seed0, Codec0, Key, Part0, Route}) ->
    Algorithm = binary_to_atom(Algorithm0, utf8),
    Mode = binary_to_atom(Mode0, utf8),
    Codec = case Codec0 of <<"utf8">> -> utf8; <<"length-prefixed">> -> 'length-prefixed' end,
    Revision = binary_to_integer(Revision0),
    Count = binary_to_integer(Count0),
    Seed = binary_to_integer(Seed0),
    Expected = binary_to_integer(Part0),
    Expected = parrot_partition:partition_for(Mode, Count, Seed, Codec, Key, Algorithm),
    Route = parrot_partition:routing_key(Layout, Revision, Mode, Count, Seed, Codec, Key, Algorithm),
    io:format("~s algorithm ok~n", [Name]),
    ok.
