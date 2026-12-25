import { describe, it, expect } from 'vitest';
import { createRequire } from 'node:module';
import path from 'node:path';
import fs from 'node:fs';
import { fileURLToPath, pathToFileURL } from 'node:url';

const root = path.resolve( path.dirname( fileURLToPath( import.meta.url )), '../..' );
const distEsmPath = path.join( root, 'dist', 'aggregator.js' );
const distCjsPath = path.join( root, 'dist', 'aggregator.cjs' );
const distDtsPath = path.join( root, 'dist', 'aggregator.d.ts' );
const distDctsPath = path.join( root, 'dist', 'aggregator.d.cts' );
const requireCjs = createRequire( import.meta.url );

describe( 'Built ESM & CJS Dual Package Exports', () =>
{
    it( 'emits dist/aggregator.js, .cjs, .d.ts, and .d.cts artifacts', () =>
    {
        // Arrange & Act & Assert
        expect( fs.existsSync( distEsmPath )).toBe( true );
        expect( fs.existsSync( distCjsPath )).toBe( true );
        expect( fs.existsSync( distDtsPath )).toBe( true );
        expect( fs.existsSync( distDctsPath )).toBe( true );
    });

    it( 'imports dist/aggregator.js cleanly in Node.js ESM with default and named exports', async () =>
    {
        // Arrange & Act
        const mod = await import( pathToFileURL( distEsmPath ).href );
        const cb = ( ids: string[]) => ids.map( id => `v_${ id }` );
        const defaultAgg = new mod.default( cb );
        const namedAgg = new mod.Aggregator( cb );
        const [ r1, r2 ] = await Promise.all([ defaultAgg.execute( 'a' ), namedAgg.execute( 'b' ) ]);

        // Assert
        expect( mod.Aggregator ).toBe( mod.default );
        expect( typeof mod.AggregatorBatchError ).toBe( 'function' );
        expect( r1 ).toBe( 'v_a' );
        expect( r2 ).toBe( 'v_b' );
    });

    it( 'requires dist/aggregator.cjs cleanly in Node.js CJS with direct, default, and named exports', async () =>
    {
        // Arrange & Act
        const mod = requireCjs( distCjsPath );
        const cb = ( ids: string[]) => ids.map( id => `v_${ id }` );
        const directAgg = new mod( cb );
        const defaultAgg = new mod.default( cb );
        const namedAgg = new mod.Aggregator( cb );
        const [ r1, r2, r3 ] = await Promise.all([
            directAgg.execute( 'a' ),
            defaultAgg.execute( 'b' ),
            namedAgg.execute( 'c' )
        ]);

        // Assert
        expect( typeof mod ).toBe( 'function' );
        expect( mod.default ).toBe( mod );
        expect( mod.Aggregator ).toBe( mod );
        expect( typeof mod.AggregatorBatchError ).toBe( 'function' );
        expect( r1 ).toBe( 'v_a' );
        expect( r2 ).toBe( 'v_b' );
        expect( r3 ).toBe( 'v_c' );
    });
});
