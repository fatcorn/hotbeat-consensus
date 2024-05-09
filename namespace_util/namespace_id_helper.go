package namespace_util

import (
	"strings"
)

const SequencerTxIdentify = "/sequencer.v1.MsgSequencerTx"
const DefaultTxNamespaceID = "101"

// GetTxNamespaceId Get NamespaceId from tx bytes
func GetTxNamespaceId(txBytes []byte) string {
	txByte := make([]byte, 0)
	txByte = append(txByte, txBytes...)
	isARollupTx := strings.Contains(string(txByte), SequencerTxIdentify)
	namespaceId := DefaultTxNamespaceID
	if isARollupTx {
		_, namespaceId = GetSequencerTxContent(txBytes)
	}
	return namespaceId
}

// GetSequencerTxContent Decode the sequencer tx bytes and return its member transaction and namespaceId
func GetSequencerTxContent(txBytes []byte) ([]byte, string) {
	tagShowTime := 0
	var tagByte byte = 10
	sequencerTxPreFix := 0
	for index, txByte := range txBytes {
		if txByte == tagByte {
			tagShowTime++
			if tagShowTime == 4 {
				sequencerTxPreFix = index + 1
				break
			}

		}
	}
	var startPrefix = sequencerTxPreFix
	transactionBytes := make([]byte, 0)
	namespaceIdBytes := make([]byte, 0)
	tagFillTime := 0
OutLooper:
	for ; sequencerTxPreFix < len(txBytes); sequencerTxPreFix++ {
		if txBytes[sequencerTxPreFix] < 128 {
			switch tagFillTime {
			// Get transaction bytes
			case 0:
				transactionBytesLen, _ := DecodeVarint(txBytes[startPrefix : sequencerTxPreFix+1])

				transactionBytes = append(transactionBytes, txBytes[sequencerTxPreFix+1:sequencerTxPreFix+1+int(transactionBytesLen)]...)
				sequencerTxPreFix += int(transactionBytesLen) + 1
				startPrefix = sequencerTxPreFix + 1
				tagFillTime++
			case 1:
				namespaceIdBytesLen, _ := DecodeVarint(txBytes[startPrefix : sequencerTxPreFix+1])
				namespaceIdBytes = append(namespaceIdBytes, txBytes[sequencerTxPreFix+1:sequencerTxPreFix+1+int(namespaceIdBytesLen)]...)
				return transactionBytes, string(namespaceIdBytes)
			default:
				break OutLooper
			}
		}
	}
	return nil, ""
}

// DecodeVarint Decode protobuf tag len
func DecodeVarint(buf []byte) (x uint64, n int) {
	for shift := uint(0); shift < 64; shift += 7 {
		if n >= len(buf) {
			return 0, 0
		}
		b := uint64(buf[n])
		n++
		// Each byte get valid byte by 3 steps, and put it to previous ret:
		// 1: b & 0x7F
		// 2: (b & 0x7F) << shift
		// 3: data | current byte b
		x |= (b & 0x7F) << shift
		if (b & 0x80) == 0 {
			return x, n
		}
	}

	// The number is too large to represent in a 64-bit value.
	return 0, 0
}
