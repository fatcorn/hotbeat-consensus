package state

func (m *ABCIResponsesInfo) ParellerMarshal() ([]byte, error) {
	size := m.Size()
	dAtA := make([]byte, size)
	n, err := m.ParellerMarshalToSizedBuffer(dAtA[:size])
	if err != nil {
		return nil, err
	}
	return dAtA[:n], nil
}

func (m *ABCIResponsesInfo) ParellerMarshalToSizedBuffer(dAtA []byte) (int, error) {
	i := len(dAtA)
	_ = i
	var l int
	_ = l
	if m.ResponseFinalizeBlock != nil {
		{
			size, err := m.ResponseFinalizeBlock.ParellerMarshalToSizedBuffer(dAtA[:i])
			if err != nil {
				return 0, err
			}
			i -= size
			i = encodeVarintTypes(dAtA, i, uint64(size))
		}
		i--
		dAtA[i] = 0x1a
	}
	if m.Height != 0 {
		i = encodeVarintTypes(dAtA, i, uint64(m.Height))
		i--
		dAtA[i] = 0x10
	}
	if m.LegacyAbciResponses != nil {
		{
			size, err := m.LegacyAbciResponses.MarshalToSizedBuffer(dAtA[:i])
			if err != nil {
				return 0, err
			}
			i -= size
			i = encodeVarintTypes(dAtA, i, uint64(size))
		}
		i--
		dAtA[i] = 0xa
	}
	return len(dAtA) - i, nil
}

func (m *ABCIResponsesInfo) MarshalAndReturnResponseFinalizeBlockData() ([]byte, []byte, error) {
	size := m.Size()
	dAtA := make([]byte, size)
	n, RFBData, err := m.ParellerMarshalToSizedBufferAndReturnResponseFinalizeBlockData(dAtA[:])
	if err != nil {
		return nil, nil, err
	}
	if n != size {
		panic("ABCIResponsesInfo MarshalFromBlockData failed")
	}
	return dAtA[:n], RFBData, nil
}

func (m *ABCIResponsesInfo) ParellerMarshalToSizedBufferAndReturnResponseFinalizeBlockData(dAtA []byte) (int, []byte, error) {
	i := len(dAtA)
	_ = i
	var l int
	_ = l
	var responseBLResponseFinalizeBlock []byte
	if m.ResponseFinalizeBlock != nil {
		{
			size, err := m.ResponseFinalizeBlock.ParellerMarshalToSizedBuffer(dAtA[:i])
			if err != nil {
				return 0, nil, err
			}
			i -= size
			responseBLResponseFinalizeBlock = make([]byte, size)
			copy(responseBLResponseFinalizeBlock, dAtA[i:i+size])
			i = encodeVarintTypes(dAtA, i, uint64(size))
		}
		i--
		dAtA[i] = 0x1a
	}
	if m.Height != 0 {
		i = encodeVarintTypes(dAtA, i, uint64(m.Height))
		i--
		dAtA[i] = 0x10
	}
	if m.LegacyAbciResponses != nil {
		{
			size, err := m.LegacyAbciResponses.MarshalToSizedBuffer(dAtA[:i])
			if err != nil {
				return 0, nil, err
			}
			i -= size
			i = encodeVarintTypes(dAtA, i, uint64(size))
		}
		i--
		dAtA[i] = 0xa
	}
	return len(dAtA) - i, responseBLResponseFinalizeBlock, nil
}

func (m *ABCIResponsesInfo) MarshalFromBlockData(blockData []byte) ([]byte, error) {
	size := m.Size()
	dAtA := make([]byte, size)
	n, err := m.MarshalToSizedBufferFromBlockData(dAtA[:size], blockData)
	if err != nil {
		return nil, err
	}
	if n != size {
		panic("ABCIResponsesInfo MarshalFromBlockData failed")
	}
	return dAtA[:n], nil
}

func (m *ABCIResponsesInfo) MarshalToSizedBufferFromBlockData(dAtA []byte, blockData []byte) (int, error) {
	i := len(dAtA)
	_ = i
	var l int
	_ = l
	if m.ResponseFinalizeBlock != nil {
		{
			postOffset := i
			//size, err := m.ResponseFinalizeBlock.ParellerMarshalToSizedBuffer(dAtA[:i])
			//if err != nil {
			//	return 0, err
			//}
			size := len(blockData)
			i -= size
			copy(dAtA[i:postOffset], blockData)
			i = encodeVarintTypes(dAtA, i, uint64(size))
		}
		i--
		dAtA[i] = 0x1a
	}
	if m.Height != 0 {
		i = encodeVarintTypes(dAtA, i, uint64(m.Height))
		i--
		dAtA[i] = 0x10
	}
	if m.LegacyAbciResponses != nil {
		{
			size, err := m.LegacyAbciResponses.MarshalToSizedBuffer(dAtA[:i])
			if err != nil {
				return 0, err
			}
			i -= size
			i = encodeVarintTypes(dAtA, i, uint64(size))
		}
		i--
		dAtA[i] = 0xa
	}
	return len(dAtA) - i, nil
}
