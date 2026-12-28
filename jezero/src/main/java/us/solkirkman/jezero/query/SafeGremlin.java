/*
 * MIT License
 *
 * Copyright (c) 2026 Robyn Kirkman
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */

package us.solkirkman.jezero.query;

import org.antlr.v4.runtime.*;
import org.antlr.v4.runtime.tree.ParseTree;
import org.apache.tinkerpop.gremlin.language.grammar.*;

import java.util.List;
import java.util.Set;

/** Parses and validates the complete request before any traversal is constructed. Never a script engine. */
public final class SafeGremlin {
    private SafeGremlin() {}

    public static final Set<String> STEPS =
            Set.of(
                    ("V E addV addE inject union as select project by "
                                    + "out in both outE inE bothE outV inV bothV otherV has hasId hasKey hasLabel hasNot hasValue "
                                    + "values value valueMap elementMap properties property propertyMap id label key drop "
                                    + "count limit range skip tail order dedup fold unfold sum min max mean group groupCount "
                                    + "and or not is where filter map flatMap local optional coalesce choose option constant "
                                    + "identity path simplePath cyclicPath repeat until emit times loops from to aggregate cap "
                                    + "sideEffect barrier fail timeLimit")
                            .split(" "));
    private static final Set<String> STRUCTURE =
            Set.of(
                    ("queryList query emptyQuery traversalSource rootTraversal "
                                    + "traversalSourceSpawnMethod chainedTraversal nestedTraversal traversalMethod traversalScope "
                                    + "traversalT traversalTShort traversalTLong traversalOrder traversalDirection traversalDirectionShort "
                                    + "traversalDirectionLong traversalCardinality traversalColumn traversalPop traversalPick traversalPredicate "
                                    + "traversalTerminalMethod booleanArgument integerArgument stringArgument stringNullableArgument "
                                    + "stringNullableArgumentVarargs dateArgument genericArgument genericArgumentVarargs genericMapArgument "
                                    + "genericMapNullableArgument nestedTraversalList nestedTraversalExpr genericCollectionLiteral "
                                    + "genericLiteralVarargs genericLiteralExpr genericMapNullableLiteral genericSetLiteral "
                                    + "stringNullableLiteralVarargs genericLiteral genericMapLiteral mapKey mapEntry stringLiteral "
                                    + "stringNullableLiteral integerLiteral floatLiteral numericLiteral booleanLiteral dateLiteral "
                                    + "nullLiteral uuidLiteral nakedKey keyword")
                            .split(" "));
    private static final Set<String> PREDICATES =
            Set.of(
                    ("eq neq lt lte gt gte inside outside between within without "
                                    + "not containing notContaining startingWith notStartingWith endingWith notEndingWith")
                            .split(" "));
    private static final Set<String> TERMINALS =
            Set.of("next", "hasNext", "iterate", "toList", "toSet");

    public static GremlinParser.QueryListContext parse(String query) {
        if (query == null || query.isBlank())
            throw new IllegalArgumentException("A nonempty Gremlin traversal is required");
        BaseErrorListener errors =
                new BaseErrorListener() {
                    @Override
                    public void syntaxError(
                            Recognizer<?, ?> r,
                            Object symbol,
                            int line,
                            int pos,
                            String message,
                            RecognitionException e) {
                        throw new IllegalArgumentException(
                                "Unsupported Gremlin syntax at " + line + ":" + pos);
                    }
                };
        var lexer = new GremlinLexer(CharStreams.fromString(query));
        lexer.removeErrorListeners();
        lexer.addErrorListener(errors);
        var parser = new GremlinParser(new CommonTokenStream(lexer));
        parser.removeErrorListeners();
        parser.addErrorListener(errors);
        var tree = parser.queryList();
        validate(tree);
        if (tree.query().isEmpty())
            throw new IllegalArgumentException("Expected a traversal rooted at g");
        for (var q : tree.query()) {
            if (q.getChildCount() != 1
                    && !(q.getChildCount() == 3 && q.traversalTerminalMethod() != null))
                throw new IllegalArgumentException("Unsupported query suffix");
            if (q.rootTraversal() == null)
                throw new IllegalArgumentException("Only traversals rooted at g are supported");
        }
        return tree;
    }

    private static void validate(ParseTree tree) {
        var pending = new java.util.ArrayDeque<ParseTree>();
        pending.add(tree);
        while (!pending.isEmpty()) {
            var node = pending.removeLast();
            validateRule(node);
            for (int i = node.getChildCount() - 1; i >= 0; i--) pending.addLast(node.getChild(i));
        }
    }

    private static void validateRule(ParseTree node) {
        if (node instanceof ParserRuleContext context) {
            String rule = GremlinParser.ruleNames[context.getRuleIndex()];
            boolean allowed = STRUCTURE.contains(rule);
            for (String prefix : List.of("traversalMethod_", "traversalSourceSpawnMethod_")) {
                if (rule.startsWith(prefix))
                    allowed = STEPS.contains(rule.substring(prefix.length()));
            }
            if (rule.startsWith("traversalPredicate_"))
                allowed = PREDICATES.contains(rule.substring(19));
            if (rule.startsWith("traversalTerminalMethod_"))
                allowed = TERMINALS.contains(rule.substring(24));
            if (!allowed)
                throw new IllegalArgumentException("Unsupported Gremlin grammar: " + rule);
            if (rule.equals("traversalSource") && !context.getText().equals("g"))
                throw new IllegalArgumentException(
                        "Only the configured traversal source g is available");
        }
    }

    public static boolean mutates(ParseTree tree) {
        var pending = new java.util.ArrayDeque<ParseTree>();
        pending.add(tree);
        while (!pending.isEmpty()) {
            var node = pending.removeFirst();
            if (node instanceof ParserRuleContext context) {
                String rule = GremlinParser.ruleNames[context.getRuleIndex()];
                if (rule.matches(
                        "(?:traversalMethod|traversalSourceSpawnMethod)_(?:addV|addE|property|drop)(?:_.*)?"))
                    return true;
            }
            for (int i = 0; i < node.getChildCount(); i++) pending.add(node.getChild(i));
        }
        return false;
    }
}
