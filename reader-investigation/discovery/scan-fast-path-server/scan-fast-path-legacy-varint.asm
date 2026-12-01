
greptime-scan-fast-path-server:     file format elf64-x86-64


Disassembly of section .text:

00000000151c63a0 <<mito2::series_index::columnar::codec::Cursor>::varint>:
    151c63a0:	53                   	push   %rbx
    151c63a1:	48 89 fb             	mov    %rdi,%rbx
    151c63a4:	48 8b 56 08          	mov    0x8(%rsi),%rdx
    151c63a8:	48 8b 4e 10          	mov    0x10(%rsi),%rcx
    151c63ac:	48 39 d1             	cmp    %rdx,%rcx
    151c63af:	73 2b                	jae    151c63dc <<mito2::series_index::columnar::codec::Cursor>::varint+0x3c>
    151c63b1:	48 8b 3e             	mov    (%rsi),%rdi
    151c63b4:	0f b6 04 0f          	movzbl (%rdi,%rcx,1),%eax
    151c63b8:	41 89 c1             	mov    %eax,%r9d
    151c63bb:	4c 8d 41 01          	lea    0x1(%rcx),%r8
    151c63bf:	4c 89 46 10          	mov    %r8,0x10(%rsi)
    151c63c3:	83 e0 7f             	and    $0x7f,%eax
    151c63c6:	45 84 c9             	test   %r9b,%r9b
    151c63c9:	78 0c                	js     151c63d7 <<mito2::series_index::columnar::codec::Cursor>::varint+0x37>
    151c63cb:	48 89 43 08          	mov    %rax,0x8(%rbx)
    151c63cf:	c6 03 ff             	movb   $0xff,(%rbx)
    151c63d2:	48 89 d8             	mov    %rbx,%rax
    151c63d5:	5b                   	pop    %rbx
    151c63d6:	c3                   	ret
    151c63d7:	49 39 d0             	cmp    %rdx,%r8
    151c63da:	75 69                	jne    151c6445 <<mito2::series_index::columnar::codec::Cursor>::varint+0xa5>
    151c63dc:	bf 18 00 00 00       	mov    $0x18,%edi
    151c63e1:	ff 15 21 b1 0a 08    	call   *0x80ab121(%rip)        # 1d271508 <_DYNAMIC+0x248>
    151c63e7:	48 85 c0             	test   %rax,%rax
    151c63ea:	0f 84 e4 01 00 00    	je     151c65d4 <<mito2::series_index::columnar::codec::Cursor>::varint+0x234>
    151c63f0:	0f 10 05 bf ab a1 ec 	movups -0x135e5441(%rip),%xmm0        # 1be0fb6 <anon.9c625584f1c108dd52885252a57a7a41.919.llvm.10042136764463977208>
    151c63f7:	0f 11 00             	movups %xmm0,(%rax)
    151c63fa:	48 b9 20 70 61 79 6c 	movabs $0x64616f6c79617020,%rcx
    151c6401:	6f 61 64 
    151c6404:	48 89 48 10          	mov    %rcx,0x10(%rax)
    151c6408:	48 8d 0d 19 70 ca eb 	lea    -0x14358fe7(%rip),%rcx        # e6d428 <anon.0c2ace59ead3a547d656f3838061dd20.121.llvm.15317967499743804111>
    151c640f:	48 89 4b 08          	mov    %rcx,0x8(%rbx)
    151c6413:	48 c7 43 10 26 00 00 	movq   $0x26,0x10(%rbx)
    151c641a:	00 
    151c641b:	48 b9 bb 00 00 00 06 	movabs $0x6000000bb,%rcx
    151c6422:	00 00 00 
    151c6425:	48 89 4b 18          	mov    %rcx,0x18(%rbx)
    151c6429:	48 c7 43 20 18 00 00 	movq   $0x18,0x20(%rbx)
    151c6430:	00 
    151c6431:	48 89 43 28          	mov    %rax,0x28(%rbx)
    151c6435:	48 c7 43 30 18 00 00 	movq   $0x18,0x30(%rbx)
    151c643c:	00 
    151c643d:	c6 03 14             	movb   $0x14,(%rbx)
    151c6440:	48 89 d8             	mov    %rbx,%rax
    151c6443:	5b                   	pop    %rbx
    151c6444:	c3                   	ret
    151c6445:	44 0f b6 4c 0f 01    	movzbl 0x1(%rdi,%rcx,1),%r9d
    151c644b:	45 89 ca             	mov    %r9d,%r10d
    151c644e:	4c 8d 41 02          	lea    0x2(%rcx),%r8
    151c6452:	4c 89 46 10          	mov    %r8,0x10(%rsi)
    151c6456:	41 83 e1 7f          	and    $0x7f,%r9d
    151c645a:	41 c1 e1 07          	shl    $0x7,%r9d
    151c645e:	4c 09 c8             	or     %r9,%rax
    151c6461:	45 84 d2             	test   %r10b,%r10b
    151c6464:	0f 89 61 ff ff ff    	jns    151c63cb <<mito2::series_index::columnar::codec::Cursor>::varint+0x2b>
    151c646a:	49 39 d0             	cmp    %rdx,%r8
    151c646d:	0f 84 69 ff ff ff    	je     151c63dc <<mito2::series_index::columnar::codec::Cursor>::varint+0x3c>
    151c6473:	44 0f b6 4c 0f 02    	movzbl 0x2(%rdi,%rcx,1),%r9d
    151c6479:	45 89 ca             	mov    %r9d,%r10d
    151c647c:	4c 8d 41 03          	lea    0x3(%rcx),%r8
    151c6480:	4c 89 46 10          	mov    %r8,0x10(%rsi)
    151c6484:	41 83 e1 7f          	and    $0x7f,%r9d
    151c6488:	41 c1 e1 0e          	shl    $0xe,%r9d
    151c648c:	4c 09 c8             	or     %r9,%rax
    151c648f:	45 84 d2             	test   %r10b,%r10b
    151c6492:	0f 89 33 ff ff ff    	jns    151c63cb <<mito2::series_index::columnar::codec::Cursor>::varint+0x2b>
    151c6498:	49 39 d0             	cmp    %rdx,%r8
    151c649b:	0f 84 3b ff ff ff    	je     151c63dc <<mito2::series_index::columnar::codec::Cursor>::varint+0x3c>
    151c64a1:	44 0f b6 4c 0f 03    	movzbl 0x3(%rdi,%rcx,1),%r9d
    151c64a7:	45 89 ca             	mov    %r9d,%r10d
    151c64aa:	4c 8d 41 04          	lea    0x4(%rcx),%r8
    151c64ae:	4c 89 46 10          	mov    %r8,0x10(%rsi)
    151c64b2:	41 83 e1 7f          	and    $0x7f,%r9d
    151c64b6:	41 c1 e1 15          	shl    $0x15,%r9d
    151c64ba:	4c 09 c8             	or     %r9,%rax
    151c64bd:	45 84 d2             	test   %r10b,%r10b
    151c64c0:	0f 89 05 ff ff ff    	jns    151c63cb <<mito2::series_index::columnar::codec::Cursor>::varint+0x2b>
    151c64c6:	49 39 d0             	cmp    %rdx,%r8
    151c64c9:	0f 84 0d ff ff ff    	je     151c63dc <<mito2::series_index::columnar::codec::Cursor>::varint+0x3c>
    151c64cf:	44 0f b6 4c 0f 04    	movzbl 0x4(%rdi,%rcx,1),%r9d
    151c64d5:	45 89 ca             	mov    %r9d,%r10d
    151c64d8:	4c 8d 41 05          	lea    0x5(%rcx),%r8
    151c64dc:	4c 89 46 10          	mov    %r8,0x10(%rsi)
    151c64e0:	41 83 e1 7f          	and    $0x7f,%r9d
    151c64e4:	49 c1 e1 1c          	shl    $0x1c,%r9
    151c64e8:	4c 09 c8             	or     %r9,%rax
    151c64eb:	45 84 d2             	test   %r10b,%r10b
    151c64ee:	0f 89 d7 fe ff ff    	jns    151c63cb <<mito2::series_index::columnar::codec::Cursor>::varint+0x2b>
    151c64f4:	49 39 d0             	cmp    %rdx,%r8
    151c64f7:	0f 84 df fe ff ff    	je     151c63dc <<mito2::series_index::columnar::codec::Cursor>::varint+0x3c>
    151c64fd:	44 0f b6 4c 0f 05    	movzbl 0x5(%rdi,%rcx,1),%r9d
    151c6503:	45 89 ca             	mov    %r9d,%r10d
    151c6506:	4c 8d 41 06          	lea    0x6(%rcx),%r8
    151c650a:	4c 89 46 10          	mov    %r8,0x10(%rsi)
    151c650e:	41 83 e1 7f          	and    $0x7f,%r9d
    151c6512:	49 c1 e1 23          	shl    $0x23,%r9
    151c6516:	4c 09 c8             	or     %r9,%rax
    151c6519:	45 84 d2             	test   %r10b,%r10b
    151c651c:	0f 89 a9 fe ff ff    	jns    151c63cb <<mito2::series_index::columnar::codec::Cursor>::varint+0x2b>
    151c6522:	49 39 d0             	cmp    %rdx,%r8
    151c6525:	0f 84 b1 fe ff ff    	je     151c63dc <<mito2::series_index::columnar::codec::Cursor>::varint+0x3c>
    151c652b:	44 0f b6 4c 0f 06    	movzbl 0x6(%rdi,%rcx,1),%r9d
    151c6531:	45 89 ca             	mov    %r9d,%r10d
    151c6534:	4c 8d 41 07          	lea    0x7(%rcx),%r8
    151c6538:	4c 89 46 10          	mov    %r8,0x10(%rsi)
    151c653c:	41 83 e1 7f          	and    $0x7f,%r9d
    151c6540:	49 c1 e1 2a          	shl    $0x2a,%r9
    151c6544:	4c 09 c8             	or     %r9,%rax
    151c6547:	45 84 d2             	test   %r10b,%r10b
    151c654a:	0f 89 7b fe ff ff    	jns    151c63cb <<mito2::series_index::columnar::codec::Cursor>::varint+0x2b>
    151c6550:	49 39 d0             	cmp    %rdx,%r8
    151c6553:	0f 84 83 fe ff ff    	je     151c63dc <<mito2::series_index::columnar::codec::Cursor>::varint+0x3c>
    151c6559:	44 0f b6 4c 0f 07    	movzbl 0x7(%rdi,%rcx,1),%r9d
    151c655f:	45 89 ca             	mov    %r9d,%r10d
    151c6562:	4c 8d 41 08          	lea    0x8(%rcx),%r8
    151c6566:	4c 89 46 10          	mov    %r8,0x10(%rsi)
    151c656a:	41 83 e1 7f          	and    $0x7f,%r9d
    151c656e:	49 c1 e1 31          	shl    $0x31,%r9
    151c6572:	4c 09 c8             	or     %r9,%rax
    151c6575:	45 84 d2             	test   %r10b,%r10b
    151c6578:	0f 89 4d fe ff ff    	jns    151c63cb <<mito2::series_index::columnar::codec::Cursor>::varint+0x2b>
    151c657e:	49 39 d0             	cmp    %rdx,%r8
    151c6581:	0f 84 55 fe ff ff    	je     151c63dc <<mito2::series_index::columnar::codec::Cursor>::varint+0x3c>
    151c6587:	44 0f b6 4c 0f 08    	movzbl 0x8(%rdi,%rcx,1),%r9d
    151c658d:	45 89 ca             	mov    %r9d,%r10d
    151c6590:	4c 8d 41 09          	lea    0x9(%rcx),%r8
    151c6594:	4c 89 46 10          	mov    %r8,0x10(%rsi)
    151c6598:	41 83 e1 7f          	and    $0x7f,%r9d
    151c659c:	49 c1 e1 38          	shl    $0x38,%r9
    151c65a0:	4c 09 c8             	or     %r9,%rax
    151c65a3:	45 84 d2             	test   %r10b,%r10b
    151c65a6:	0f 89 1f fe ff ff    	jns    151c63cb <<mito2::series_index::columnar::codec::Cursor>::varint+0x2b>
    151c65ac:	49 39 d0             	cmp    %rdx,%r8
    151c65af:	0f 84 27 fe ff ff    	je     151c63dc <<mito2::series_index::columnar::codec::Cursor>::varint+0x3c>
    151c65b5:	0f b6 54 0f 09       	movzbl 0x9(%rdi,%rcx,1),%edx
    151c65ba:	48 83 c1 0a          	add    $0xa,%rcx
    151c65be:	48 89 4e 10          	mov    %rcx,0x10(%rsi)
    151c65c2:	48 83 fa 01          	cmp    $0x1,%rdx
    151c65c6:	77 1c                	ja     151c65e4 <<mito2::series_index::columnar::codec::Cursor>::varint+0x244>
    151c65c8:	48 c1 e2 3f          	shl    $0x3f,%rdx
    151c65cc:	48 09 d0             	or     %rdx,%rax
    151c65cf:	e9 f7 fd ff ff       	jmp    151c63cb <<mito2::series_index::columnar::codec::Cursor>::varint+0x2b>
    151c65d4:	bf 01 00 00 00       	mov    $0x1,%edi
    151c65d9:	be 18 00 00 00       	mov    $0x18,%esi
    151c65de:	ff 15 04 af 0a 08    	call   *0x80aaf04(%rip)        # 1d2714e8 <_DYNAMIC+0x228>
    151c65e4:	bf 16 00 00 00       	mov    $0x16,%edi
    151c65e9:	ff 15 19 af 0a 08    	call   *0x80aaf19(%rip)        # 1d271508 <_DYNAMIC+0x248>
    151c65ef:	48 85 c0             	test   %rax,%rax
    151c65f2:	74 55                	je     151c6649 <<mito2::series_index::columnar::codec::Cursor>::varint+0x2a9>
    151c65f4:	0f 10 05 8a af a1 ec 	movups -0x135e5076(%rip),%xmm0        # 1be1585 <anon.9c625584f1c108dd52885252a57a7a41.1215.llvm.10042136764463977208+0x1d>
    151c65fb:	0f 11 00             	movups %xmm0,(%rax)
    151c65fe:	48 b9 6f 76 65 72 66 	movabs $0x776f6c667265766f,%rcx
    151c6605:	6c 6f 77 
    151c6608:	48 89 48 0e          	mov    %rcx,0xe(%rax)
    151c660c:	c6 03 14             	movb   $0x14,(%rbx)
    151c660f:	48 8d 0d 12 6e ca eb 	lea    -0x143591ee(%rip),%rcx        # e6d428 <anon.0c2ace59ead3a547d656f3838061dd20.121.llvm.15317967499743804111>
    151c6616:	48 89 4b 08          	mov    %rcx,0x8(%rbx)
    151c661a:	48 c7 43 10 26 00 00 	movq   $0x26,0x10(%rbx)
    151c6621:	00 
    151c6622:	48 b9 bb 00 00 00 06 	movabs $0x6000000bb,%rcx
    151c6629:	00 00 00 
    151c662c:	48 89 4b 18          	mov    %rcx,0x18(%rbx)
    151c6630:	48 c7 43 20 16 00 00 	movq   $0x16,0x20(%rbx)
    151c6637:	00 
    151c6638:	48 89 43 28          	mov    %rax,0x28(%rbx)
    151c663c:	48 c7 43 30 16 00 00 	movq   $0x16,0x30(%rbx)
    151c6643:	00 
    151c6644:	48 89 d8             	mov    %rbx,%rax
    151c6647:	5b                   	pop    %rbx
    151c6648:	c3                   	ret
    151c6649:	bf 01 00 00 00       	mov    $0x1,%edi
    151c664e:	be 16 00 00 00       	mov    $0x16,%esi
    151c6653:	ff 15 8f ae 0a 08    	call   *0x80aae8f(%rip)        # 1d2714e8 <_DYNAMIC+0x228>
